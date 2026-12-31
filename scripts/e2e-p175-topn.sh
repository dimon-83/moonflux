#!/bin/bash
# E2E-P175-TOPN: std.topn — generic windowed top-N by numeric score.
#
# A-slice operator: one active tumbling event-time window per record key; a
# record in a later window closes the current window and emits its top entries.
# Uses the direct wasm artifact path (not the embedded catalog).
#
# Covered:
#   1. desc ranking (default order), top-n truncation, deterministic tie-break,
#      per-key grouping, and state carried across op batches (batch size 2)
#   2. asc ranking, numeric labels preserved as JSON numbers, default
#      time_format=iso8601, global ranking via keyconst (group "all")
#   3. late=reject (default) refuses the batch by name with no output/state;
#      late=drop skips + counts (cumulative, surviving batch boundaries)
#   4. state recovery: a second process continues the open windows from the
#      state topic (no re-emission, no EOF flush of the trailing window)
#   5. state written for a different config is refused by name
#   6. invalid configs refused (n cap/missing/fractional, bad order/window/
#      late/time_format, unknown key, missing fields); n=1000 accepted
#   7. missing/null score ignored + empty windows not emitted; non-numeric
#      score and unusable label refused; duplicate labels are separate
#      candidates (never aggregated)
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p175.XXXXXX)"
PASS=0

fail() { echo "E2E-P175-TOPN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P175-TOPN PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build operator modules"; }

op_wasm() {
  local f="$ROOT/_build/wasm/debug/build/apps/$1/$1.wasm"
  [ -f "$f" ] || f="$ROOT/_build/wasm/release/build/apps/$1/$1.wasm"
  [ -f "$f" ] || fail "missing wasm artifact for $1 (run scripts/build-operators.sh)"
  echo "$f"
}
KEYFIELD="$(op_wasm operator-keyfield)"
KEYCONST="$(op_wasm operator-keyconst)"
TOPN="$(op_wasm operator-topn)"

# write_spec <out> <name> <data> <state-topic> <out-topic> <key-kind> <topn-config-json>
# The spec fans out to stdout (easy empty assertions) and to an output topic
# (so the emitted record key group@window_start can be asserted).
write_spec() {
  python3 - "$1" "$2" "$3" "$4" "$5" "$6" "$7" "$KEYFIELD" "$KEYCONST" "$TOPN" <<'PY'
import json, sys
out, name, data, state, out_topic, key_kind, topn_cfg = sys.argv[1:8]
keyfield, keyconst, topn = sys.argv[8:11]
if key_kind == "keyfield":
    key_mod, key_cfg = keyfield, {"field": "region"}
elif key_kind == "keyconst":
    key_mod, key_cfg = keyconst, {"key": "all"}
else:
    raise SystemExit("bad key kind: " + key_kind)
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": {"type": "file", "path": data},
        "topic": {"name": name + "-in"},
        "state": {"topic": state},
        "transforms": [
            {"type": "wasm", "module": key_mod, "config": key_cfg},
            {"type": "wasm", "module": topn, "config": json.loads(topn_cfg)},
        ],
        "sinks": [{"type": "stdout"}, {"type": "topic", "name": out_topic}],
    },
}
with open(out, "w", encoding="utf-8") as f:
    json.dump(spec, f, indent=2)
PY
}

# read_topic <topic> <data-dir> <file>: consume from offset 0 (stderr dropped)
read_topic() {
  "$EXE" consume --topic "$1" --data-dir "$2" --from 0 2>/dev/null > "$3"
}

# assert_topic_empty <label> <topic> <data-dir>
assert_topic_empty() {
  if read_topic "$2" "$3" "$WORK/empty.tsv"; then
    [ ! -s "$WORK/empty.tsv" ] || { cat "$WORK/empty.tsv" >&2; fail "$1: topic $2 is not empty"; }
  fi
}

# ---- fixtures -------------------------------------------------------------
cat > "$WORK/one.jsonl" <<'EOF'
{"region":"east","customer":"alice","total":90,"ts":0}
EOF

cat > "$WORK/perkey.jsonl" <<'EOF'
{"region":"east","customer":"alice","total":90,"ts":0}
{"region":"east","customer":"bob","total":80,"ts":1000}
{"region":"east","customer":"carol","total":80,"ts":2000}
{"region":"east","customer":"dave","total":70,"ts":3000}
{"region":"west","customer":"zoe","total":50,"ts":500}
{"region":"west","customer":"yuri","total":95,"ts":1500}
{"region":"west","customer":"xena","total":50,"ts":2500}
{"region":"west","customer":"walt","total":10,"ts":3500}
{"region":"east","customer":"erin","total":60,"ts":10000}
{"region":"west","customer":"vera","total":98,"ts":11000}
EOF

cat > "$WORK/asc.jsonl" <<'EOF'
{"customer_id":10,"total":5,"ts":"2024-01-01T00:00:00Z"}
{"customer_id":2,"total":5,"ts":"2024-01-01T00:00:01Z"}
{"customer_id":7,"total":3,"ts":"2024-01-01T00:00:02Z"}
{"customer_id":9,"total":8,"ts":"2024-01-01T00:00:03Z"}
{"customer_id":1,"total":1,"ts":"2024-01-01T00:00:10Z"}
EOF

cat > "$WORK/late-reject.jsonl" <<'EOF'
{"region":"east","customer":"alice","total":90,"ts":0}
{"region":"east","customer":"bob","total":80,"ts":10000}
{"region":"east","customer":"old","total":99,"ts":5000}
EOF

cat > "$WORK/late-drop.jsonl" <<'EOF'
{"region":"east","customer":"alice","total":90,"ts":0}
{"region":"east","customer":"bob","total":80,"ts":1000}
{"region":"east","customer":"carol","total":70,"ts":2000}
{"region":"east","customer":"dave","total":60,"ts":10000}
{"region":"east","customer":"old","total":99,"ts":3000}
{"region":"east","customer":"erin","total":50,"ts":11000}
{"region":"east","customer":"old2","total":88,"ts":4000}
{"region":"east","customer":"frank","total":40,"ts":20000}
{"region":"east","customer":"gina","total":30,"ts":21000}
{"region":"east","customer":"hank","total":20,"ts":30000}
EOF

cat > "$WORK/recover-part1.jsonl" <<'EOF'
{"region":"east","customer":"alice","total":90,"ts":0}
{"region":"east","customer":"bob","total":80,"ts":1000}
{"region":"west","customer":"yuri","total":95,"ts":500}
{"region":"west","customer":"zoe","total":50,"ts":1500}
EOF

cat > "$WORK/recover-part2.jsonl" <<'EOF'
{"region":"east","customer":"carol","total":70,"ts":2000}
{"region":"west","customer":"xena","total":85,"ts":2500}
{"region":"east","customer":"dave","total":60,"ts":10000}
{"region":"west","customer":"vera","total":40,"ts":11000}
EOF

cat > "$WORK/ignored.jsonl" <<'EOF'
{"region":"east","customer":"alice","total":90,"ts":0}
{"region":"east","customer":"nullscore","total":null,"ts":1000}
{"region":"east","customer":"missing","ts":2000}
{"region":"east","customer":"bob","total":80,"ts":3000}
{"region":"east","customer":"x","total":null,"ts":10000}
{"region":"east","customer":"y","ts":11000}
{"region":"east","customer":"z","total":50,"ts":20000}
{"region":"east","customer":"w","total":40,"ts":30000}
EOF

cat > "$WORK/bad-score.jsonl" <<'EOF'
{"region":"east","customer":"alice","total":"ninety","ts":0}
EOF

cat > "$WORK/bad-label.jsonl" <<'EOF'
{"region":"east","customer":null,"total":90,"ts":0}
EOF

cat > "$WORK/duplicates.jsonl" <<'EOF'
{"region":"east","customer":"dave","total":50,"ts":0}
{"region":"east","customer":"dave","total":50,"ts":1000}
{"region":"east","customer":"erin","total":90,"ts":2000}
{"region":"east","customer":"frank","total":80,"ts":3000}
{"region":"east","customer":"gina","total":10,"ts":4000}
{"region":"east","customer":"colin","total":5,"ts":10000}
EOF

# ---- 1. desc (default order), truncation, ties, per-key, across batches ----
CFG_DESC='{"label_field":"customer","score_field":"total","n":3,"time_field":"ts","time_format":"epoch_ms","window_ms":10000}'
write_spec "$WORK/spec-desc.json" "p175-desc" "$WORK/perkey.jsonl" "p175-desc-state" "p175-desc-out" keyfield "$CFG_DESC"
MOONFLUX_OP_BATCH_RECORDS=2 "$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec-desc.json" > "$WORK/desc.out" 2> "$WORK/desc.err" ||
  { tail -5 "$WORK/desc.err" >&2; fail "1: desc pipeline failed"; }
read_topic "p175-desc-out" "$WORK/d1" "$WORK/desc.tsv" || { cat "$WORK/desc.err" >&2; fail "1: could not read output topic"; }
python3 - "$WORK/desc.tsv" <<'PY' || fail "1: desc ranking/ties/grouping are wrong"
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.rstrip("\n")
    if line.strip():
        parts = line.split("\t")
        assert len(parts) >= 4, parts
        rows.append((parts[2], json.loads(parts[3])))
assert [k for k, _ in rows] == ["east@0", "west@0"], rows
want = [
    {"window_start": 0, "window_end": 10000, "group": "east",
     "top": [{"rank": 1, "label": "alice", "score": 90},
             {"rank": 2, "label": "bob", "score": 80},
             {"rank": 3, "label": "carol", "score": 80}]},
    {"window_start": 0, "window_end": 10000, "group": "west",
     "top": [{"rank": 1, "label": "yuri", "score": 95},
             {"rank": 2, "label": "xena", "score": 50},
             {"rank": 3, "label": "zoe", "score": 50}]},
]
for (key, got), exp in zip(rows, want):
    assert got == exp, f"{key}: got {got!r}, want {exp!r}"
    assert "late_dropped" not in got, f"{key}: late_dropped must be absent for late=reject"
assert len(rows) == 2, f"trailing windows must stay open, got {rows!r}"
PY
pass "1. desc ranking kept top 3 (dave/walt dropped), broke 80/80 and 50/50 ties by label JSON text, kept groups independent across 2-record batches, and left trailing windows open"

# ---- 2. asc, numeric label preserved, default iso8601, global keyconst ----
CFG_ASC='{"label_field":"customer_id","score_field":"total","n":3,"order":"asc","time_field":"ts","window_ms":10000}'
write_spec "$WORK/spec-asc.json" "p175-asc" "$WORK/asc.jsonl" "p175-asc-state" "p175-asc-out" keyconst "$CFG_ASC"
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/spec-asc.json" > "$WORK/asc.out" 2> "$WORK/asc.err" ||
  { tail -5 "$WORK/asc.err" >&2; fail "2: asc pipeline failed"; }
read_topic "p175-asc-out" "$WORK/d2" "$WORK/asc.tsv" || { cat "$WORK/asc.err" >&2; fail "2: could not read output topic"; }
python3 - "$WORK/asc.tsv" <<'PY' || fail "2: asc/iso8601/numeric-label result is wrong"
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.rstrip("\n")
    if line.strip():
        parts = line.split("\t")
        rows.append((parts[2], json.loads(parts[3])))
assert len(rows) == 1, rows
key, got = rows[0]
assert key == "all@1704067200000", key
want = {"window_start": 1704067200000, "window_end": 1704067210000, "group": "all",
        "top": [{"rank": 1, "label": 7, "score": 3},
                {"rank": 2, "label": 10, "score": 5},
                {"rank": 3, "label": 2, "score": 5}]}
assert got == want, f"got {got!r}, want {want!r}"
# numeric labels stay JSON numbers (not stringified) and ties use JSON text:
# "10" < "2", not numeric 2 < 10
for entry in got["top"]:
    assert not isinstance(entry["label"], str), entry
PY
pass "2. asc ranking, default iso8601 windowing, numeric labels preserved as numbers, JSON-text tie-break (\"10\" before \"2\"), global keyconst group all"

# ---- 3a. late=reject (default) refuses the whole batch, fail-closed ----
CFG_REJECT='{"label_field":"customer","score_field":"total","n":2,"time_field":"ts","time_format":"epoch_ms","window_ms":10000}'
write_spec "$WORK/spec-reject.json" "p175-reject" "$WORK/late-reject.jsonl" "p175-reject-state" "p175-reject-out" keyfield "$CFG_REJECT"
if "$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/spec-reject.json" > "$WORK/reject.out" 2> "$WORK/reject.err"; then
  fail "3a: late row was accepted under default late=reject"
fi
grep -q "late record" "$WORK/reject.err" || { tail -5 "$WORK/reject.err" >&2; fail "3a: refusal does not name the late record"; }
grep -q "late=reject" "$WORK/reject.err" || { tail -5 "$WORK/reject.err" >&2; fail "3a: refusal does not name late=reject"; }
[ ! -s "$WORK/reject.out" ] || fail "3a: rejected batch emitted to stdout"
assert_topic_empty "3a out" "p175-reject-out" "$WORK/d3"
assert_topic_empty "3a state" "p175-reject-state" "$WORK/d3"
pass "3a. late row refused by name under default late=reject; no sink output and no state written (fail-closed)"

# ---- 3b. late=drop skips, counts cumulatively across batches and windows ----
CFG_DROP='{"label_field":"customer","score_field":"total","n":2,"time_field":"ts","time_format":"epoch_ms","window_ms":10000,"late":"drop"}'
write_spec "$WORK/spec-drop.json" "p175-drop" "$WORK/late-drop.jsonl" "p175-drop-state" "p175-drop-out" keyfield "$CFG_DROP"
MOONFLUX_OP_BATCH_RECORDS=2 "$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/spec-drop.json" > "$WORK/drop.out" 2> "$WORK/drop.err" ||
  { tail -5 "$WORK/drop.err" >&2; fail "3b: late=drop pipeline failed"; }
read_topic "p175-drop-out" "$WORK/d4" "$WORK/drop.tsv" || { cat "$WORK/drop.err" >&2; fail "3b: could not read output topic"; }
python3 - "$WORK/drop.tsv" <<'PY' || fail "3b: late=drop output is wrong"
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.rstrip("\n")
    if line.strip():
        parts = line.split("\t")
        rows.append((parts[2], json.loads(parts[3])))
want = [
    ("east@0", {"window_start": 0, "window_end": 10000, "group": "east",
                "top": [{"rank": 1, "label": "alice", "score": 90},
                        {"rank": 2, "label": "bob", "score": 80}], "late_dropped": 0}),
    ("east@10000", {"window_start": 10000, "window_end": 20000, "group": "east",
                    "top": [{"rank": 1, "label": "dave", "score": 60},
                            {"rank": 2, "label": "erin", "score": 50}], "late_dropped": 2}),
    ("east@20000", {"window_start": 20000, "window_end": 30000, "group": "east",
                    "top": [{"rank": 1, "label": "frank", "score": 40},
                            {"rank": 2, "label": "gina", "score": 30}], "late_dropped": 2}),
]
assert rows == want, f"got {rows!r}, want {want!r}"
PY
pass "3b. late=drop skipped old/old2 (even at score 99/88), counted late_dropped 0->2 across 2-record batches, and reported the cumulative count on each closed window"

# ---- 4. second run / state recovery across processes ----
CFG_REC='{"label_field":"customer","score_field":"total","n":3,"time_field":"ts","time_format":"epoch_ms","window_ms":10000,"late":"reject"}'
write_spec "$WORK/spec-rec1.json" "p175-recover" "$WORK/recover-part1.jsonl" "p175-recover-state" "p175-recover-out1" keyfield "$CFG_REC"
write_spec "$WORK/spec-rec2.json" "p175-recover" "$WORK/recover-part2.jsonl" "p175-recover-state" "p175-recover-out2" keyfield "$CFG_REC"
"$EXE" pipeline run --data-dir "$WORK/drec" --spec "$WORK/spec-rec1.json" > "$WORK/rec1.out" 2> "$WORK/rec1.err" ||
  { tail -5 "$WORK/rec1.err" >&2; fail "4: first run failed"; }
[ ! -s "$WORK/rec1.out" ] || fail "4: first run emitted a window before any later-window record"
assert_topic_empty "4 run1 out" "p175-recover-out1" "$WORK/drec"
read_topic "p175-recover-state" "$WORK/drec" "$WORK/rec-state1.tsv" || { cat "$WORK/rec1.err" >&2; fail "4: could not read state topic after run 1"; }
python3 - "$WORK/rec-state1.tsv" <<'PY' || fail "4: state after run 1 is not the expected keyed state"
import json, sys
latest = {}
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.rstrip("\n")
    if line.strip():
        parts = line.split("\t")
        latest[parts[2]] = json.loads(parts[3])
assert len(latest) == 2, latest
by_group = {}
for key, val in latest.items():
    if key.endswith("/east"):
        by_group["east"] = val
    elif key.endswith("/west"):
        by_group["west"] = val
assert set(by_group) == {"east", "west"}, latest
for group, want_cands, want_scores in [
    ("east", ["alice", "bob"], [90, 80]),
    ("west", ["yuri", "zoe"], [95, 50]),
]:
    st = by_group[group]
    assert st["v"] == 1 and isinstance(st["sig"], str) and st["sig"], st
    assert st["window_start"] == 0, st
    assert [c["label"] for c in st["candidates"]] == want_cands, st
    assert [c["score"] for c in st["candidates"]] == want_scores, st
    assert st["late_dropped"] == 0, st
PY
"$EXE" pipeline run --data-dir "$WORK/drec" --spec "$WORK/spec-rec2.json" > "$WORK/rec2.out" 2> "$WORK/rec2.err" ||
  { tail -5 "$WORK/rec2.err" >&2; fail "4: second run failed"; }
read_topic "p175-recover-out2" "$WORK/drec" "$WORK/rec2.tsv" || { cat "$WORK/rec2.err" >&2; fail "4: could not read second run output topic"; }
python3 - "$WORK/rec2.tsv" <<'PY' || fail "4: recovered top lists are wrong"
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.rstrip("\n")
    if line.strip():
        parts = line.split("\t")
        rows.append((parts[2], json.loads(parts[3])))
want = [
    ("east@0", {"window_start": 0, "window_end": 10000, "group": "east",
                "top": [{"rank": 1, "label": "alice", "score": 90},
                        {"rank": 2, "label": "bob", "score": 80},
                        {"rank": 3, "label": "carol", "score": 70}]}),
    ("west@0", {"window_start": 0, "window_end": 10000, "group": "west",
                "top": [{"rank": 1, "label": "yuri", "score": 95},
                        {"rank": 2, "label": "xena", "score": 85},
                        {"rank": 3, "label": "zoe", "score": 50}]}),
]
assert rows == want, f"got {rows!r}, want {want!r}"
PY
read_topic "p175-recover-state" "$WORK/drec" "$WORK/rec-state2.tsv" || fail "4: could not read state after run 2"
python3 - "$WORK/rec-state2.tsv" <<'PY' || fail "4: state after run 2 did not advance to the open window"
import json, sys
latest = {}
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.rstrip("\n")
    if line.strip():
        parts = line.split("\t")
        latest[parts[2]] = json.loads(parts[3])
assert len(latest) == 2, latest
for key, st in latest.items():
    assert st["window_start"] == 10000, (key, st)
    if key.endswith("/east"):
        assert [c["label"] for c in st["candidates"]] == ["dave"], st
    elif key.endswith("/west"):
        assert [c["label"] for c in st["candidates"]] == ["vera"], st
    else:
        raise AssertionError(key)
PY
pass "4. second process recovered both open windows from keyed state (alice/bob + carol, yuri/zoe + xena) and left the trailing windows un-emitted"

# ---- 5. state from a different config is refused by name ----
CFG_REC_OTHER='{"label_field":"customer","score_field":"total","n":2,"time_field":"ts","time_format":"epoch_ms","window_ms":10000,"late":"reject"}'
write_spec "$WORK/spec-mismatch.json" "p175-recover" "$WORK/recover-part2.jsonl" "p175-recover-state" "p175-mismatch-out" keyfield "$CFG_REC_OTHER"
if "$EXE" pipeline run --data-dir "$WORK/drec" --spec "$WORK/spec-mismatch.json" > "$WORK/mismatch.out" 2> "$WORK/mismatch.err"; then
  fail "5: state written under another n was accepted"
fi
grep -q "different configuration" "$WORK/mismatch.err" || { tail -5 "$WORK/mismatch.err" >&2; fail "5: config-mismatch refusal is not named"; }
[ ! -s "$WORK/mismatch.out" ] || fail "5: mismatched state still emitted"
assert_topic_empty "5 out" "p175-mismatch-out" "$WORK/drec"
pass "5. state keyed/versioned/signed for another n refused by name with no output"

# ---- 6. invalid configs refused; n=1000 accepted ----
BAD_CONFIGS=(
  '{"label_field":"customer","score_field":"total","n":0,"time_field":"ts","window_ms":10000}'
  '{"label_field":"customer","score_field":"total","n":1001,"time_field":"ts","window_ms":10000}'
  '{"label_field":"customer","score_field":"total","n":1.5,"time_field":"ts","window_ms":10000}'
  '{"label_field":"customer","score_field":"total","n":"3","time_field":"ts","window_ms":10000}'
  '{"label_field":"customer","score_field":"total","time_field":"ts","window_ms":10000}'
  '{"label_field":"customer","score_field":"total","n":3,"order":"sideways","time_field":"ts","window_ms":10000}'
  '{"label_field":"customer","score_field":"total","n":3,"time_field":"ts","window_ms":0}'
  '{"label_field":"customer","score_field":"total","n":3,"time_field":"ts","window_ms":10000,"late":"ignore"}'
  '{"label_field":"customer","score_field":"total","n":3,"time_field":"ts","window_ms":10000,"time_format":"unix"}'
  '{"label_field":"customer","score_field":"total","n":3,"time_field":"ts","window_ms":10000,"bogus":1}'
  '{"score_field":"total","n":3,"time_field":"ts","window_ms":10000}'
  '{"label_field":"customer","n":3,"time_field":"ts","window_ms":10000}'
  '{"label_field":"customer","score_field":"total","n":3,"window_ms":10000}'
)
idx=0
for cfg in "${BAD_CONFIGS[@]}"; do
  idx=$((idx + 1))
  write_spec "$WORK/spec-bad-$idx.json" "p175-bad-$idx" "$WORK/one.jsonl" "p175-bad-$idx-state" "p175-bad-$idx-out" keyfield "$cfg"
  if "$EXE" pipeline run --data-dir "$WORK/dbad-$idx" --spec "$WORK/spec-bad-$idx.json" > "$WORK/bad-$idx.out" 2> "$WORK/bad-$idx.err"; then
    fail "6: invalid config #$idx was accepted: $cfg"
  fi
  grep -q "operator rejected its config" "$WORK/bad-$idx.err" ||
    { tail -5 "$WORK/bad-$idx.err" >&2; fail "6: config #$idx refusal did not come from mf_op_init: $cfg"; }
  [ ! -s "$WORK/bad-$idx.out" ] || fail "6: invalid config #$idx produced output"
done
CFG_N1000='{"label_field":"customer","score_field":"total","n":1000,"order":"desc","time_field":"ts","time_format":"epoch_ms","window_ms":10000}'
write_spec "$WORK/spec-n1000.json" "p175-n1000" "$WORK/perkey.jsonl" "p175-n1000-state" "p175-n1000-out" keyfield "$CFG_N1000"
"$EXE" pipeline run --data-dir "$WORK/dn1000" --spec "$WORK/spec-n1000.json" > "$WORK/n1000.out" 2> "$WORK/n1000.err" ||
  { tail -5 "$WORK/n1000.err" >&2; fail "6: n=1000 (the cap) was rejected"; }
read_topic "p175-n1000-out" "$WORK/dn1000" "$WORK/n1000.tsv" || fail "6: could not read n=1000 output topic"
python3 - "$WORK/n1000.tsv" <<'PY' || fail "6: n=1000 output is wrong"
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.rstrip("\n")
    if line.strip():
        parts = line.split("\t")
        rows.append((parts[2], json.loads(parts[3])))
by_key = dict(rows)
assert list(by_key) == ["east@0", "west@0"], rows
# east and west each have 4 candidates in window 0: n=1000 keeps them all
assert len(by_key["east@0"]["top"]) == 4, by_key["east@0"]
assert len(by_key["west@0"]["top"]) == 4, by_key["west@0"]
PY
pass "6. 13 invalid configs refused by init (n=0/1001/1.5/\"3\"/missing, bad order/window/late/time_format, unknown key, missing fields); n=1000 accepted"

# ---- 7a. missing/null score ignored; empty windows not emitted ----
CFG_IGN='{"label_field":"customer","score_field":"total","n":2,"order":"desc","time_field":"ts","time_format":"epoch_ms","window_ms":10000,"late":"reject"}'
write_spec "$WORK/spec-ignored.json" "p175-ignored" "$WORK/ignored.jsonl" "p175-ignored-state" "p175-ignored-out" keyfield "$CFG_IGN"
"$EXE" pipeline run --data-dir "$WORK/d7" --spec "$WORK/spec-ignored.json" > "$WORK/ignored.out" 2> "$WORK/ignored.err" ||
  { tail -5 "$WORK/ignored.err" >&2; fail "7a: ignored/null-score pipeline failed"; }
read_topic "p175-ignored-out" "$WORK/d7" "$WORK/ignored.tsv" || fail "7a: could not read output topic"
python3 - "$WORK/ignored.tsv" <<'PY' || fail "7a: ignored/null-score/empty-window result is wrong"
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.rstrip("\n")
    if line.strip():
        parts = line.split("\t")
        rows.append((parts[2], json.loads(parts[3])))
want = [
    ("east@0", {"window_start": 0, "window_end": 10000, "group": "east",
                "top": [{"rank": 1, "label": "alice", "score": 90},
                        {"rank": 2, "label": "bob", "score": 80}]}),
    ("east@20000", {"window_start": 20000, "window_end": 30000, "group": "east",
                    "top": [{"rank": 1, "label": "z", "score": 50}]}),
]
assert rows == want, f"got {rows!r}, want {want!r}"
PY
pass "7a. missing/null scores were ignored for ranking but still advanced windows; the window with only ignored rows (10000) emitted nothing"

# ---- 7b. non-numeric score refused; 7c. unusable label refused ----
write_spec "$WORK/spec-bad-score.json" "p175-bad-score" "$WORK/bad-score.jsonl" "p175-bad-score-state" "p175-bad-score-out" keyfield "$CFG_IGN"
if "$EXE" pipeline run --data-dir "$WORK/d7b" --spec "$WORK/spec-bad-score.json" > "$WORK/bad-score.out" 2> "$WORK/bad-score.err"; then
  fail "7b: non-numeric score was accepted"
fi
grep -q "score_field total must be a number" "$WORK/bad-score.err" ||
  { tail -5 "$WORK/bad-score.err" >&2; fail "7b: non-numeric score refusal is not named"; }
[ ! -s "$WORK/bad-score.out" ] || fail "7b: refused batch produced output"
write_spec "$WORK/spec-bad-label.json" "p175-bad-label" "$WORK/bad-label.jsonl" "p175-bad-label-state" "p175-bad-label-out" keyfield "$CFG_IGN"
if "$EXE" pipeline run --data-dir "$WORK/d7c" --spec "$WORK/spec-bad-label.json" > "$WORK/bad-label.out" 2> "$WORK/bad-label.err"; then
  fail "7c: unusable label was accepted"
fi
grep -q "label_field customer must be a JSON string or number" "$WORK/bad-label.err" ||
  { tail -5 "$WORK/bad-label.err" >&2; fail "7c: unusable label refusal is not named"; }
[ ! -s "$WORK/bad-label.out" ] || fail "7c: refused batch produced output"
pass "7b/7c. non-numeric score and unusable (null) label refused by name, fail-closed"

# ---- 7d. duplicate labels are separate candidates, never aggregated ----
CFG_DUP='{"label_field":"customer","score_field":"total","n":4,"order":"desc","time_field":"ts","time_format":"epoch_ms","window_ms":10000}'
write_spec "$WORK/spec-dup.json" "p175-dup" "$WORK/duplicates.jsonl" "p175-dup-state" "p175-dup-out" keyfield "$CFG_DUP"
"$EXE" pipeline run --data-dir "$WORK/d7d" --spec "$WORK/spec-dup.json" > "$WORK/dup.out" 2> "$WORK/dup.err" ||
  { tail -5 "$WORK/dup.err" >&2; fail "7d: duplicate-label pipeline failed"; }
read_topic "p175-dup-out" "$WORK/d7d" "$WORK/dup.tsv" || fail "7d: could not read output topic"
python3 - "$WORK/dup.tsv" <<'PY' || fail "7d: duplicate labels were aggregated or truncated wrongly"
import json, sys
rows = []
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.rstrip("\n")
    if line.strip():
        parts = line.split("\t")
        rows.append((parts[2], json.loads(parts[3])))
assert len(rows) == 1 and rows[0][0] == "east@0", rows
got = rows[0][1]
want = {"window_start": 0, "window_end": 10000, "group": "east",
        "top": [{"rank": 1, "label": "erin", "score": 90},
                {"rank": 2, "label": "frank", "score": 80},
                {"rank": 3, "label": "dave", "score": 50},
                {"rank": 4, "label": "dave", "score": 50}]}
assert got == want, f"got {got!r}, want {want!r}"
PY
pass "7d. two dave records stayed two 50-point candidates (not one 100-point aggregate); top-4 kept both and dropped gina/colin"

echo "E2E-P175-TOPN: $PASS passed"
