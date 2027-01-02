#!/bin/bash
# E2E-P177-SEQUENCE: std.sequence — bounded generic ordered event-time pattern
# matching over ABI v3 keyed state.
#
#   keyed event stream -> keyfield -> sequence(pattern steps, within_ms)
#                      -> one record per complete match
#
# The operator emits only complete matches and persists one state entry per
# group. Uses the direct wasm artifact path (not the embedded catalog), so this
# gate does not depend on scripts/build-operators.sh or catalog generation
# having been updated for the new package yet.
#
# Covered:
#   1. positive sequence, group isolation, dotted capture paths, missing
#      capture -> null, inclusive within_ms boundary, output key/timestamp
#   2. overlap/repeated starts (oldest first, shared completing event),
#      repeated steps (one event per step, no A1/A3 skip match), one-step
#      pattern, and the full scalar predicate set incl. wildcard/negative
#   3. event-time timeout/expiry with exact boundary and too-late completion
#   4. EOF finish: open attempts counted/cleared, no timeout output
#   5. late=reject fail-closed vs late=drop counted, equal timestamps accepted
#   6. invalid configs rejected at init; empty config refused at apply;
#      malformed input/time refused; ISO-8601 positive and non-Z refusal
#   7. cross-run state recovery, seq continuity, policy-only config changes,
#      semantic config mismatch, strict unknown state version
#   8. bounds: max_active refusal + raise-limit replay, state/output byte caps,
#      host MOONFLUX_STATE_KEYS refusal, lowering max_active below stored
#      attempts refused without overwriting
#   9. explicit host idle watermark expires an open attempt (no output)
#  10. determinism across fresh runs and host batch sizes; guest structure
#      (no imports, v1+v3+watermark exports) and manifest surface
#  11. accepting maximum pattern/step/predicate/capture limits
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p177.XXXXXX)"
PASS=0
RUN_PID=""

fail() { echo "E2E-P177-SEQUENCE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P177-SEQUENCE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
cp "$EXE" "$WORK/moonflux.exe" || fail "could not copy $EXE"
chmod +x "$WORK/moonflux.exe"
EXE="$WORK/moonflux.exe"

# Build an operator package directly and make its wasm artifact import-free.
ensure_operator() {
  local pkg="$1"
  moon build --target wasm "apps/$pkg" >> "$WORK/build.log" 2>&1 ||
    { tail -30 "$WORK/build.log" >&2; fail "could not build apps/$pkg"; }
  local wat="$ROOT/_build/wasm/debug/build/apps/$pkg/$pkg.wat"
  local wasm="$ROOT/_build/wasm/debug/build/apps/$pkg/$pkg.wasm"
  rm -f "$wat"
  moon build --target wasm --output-wat "apps/$pkg" >> "$WORK/build.log" 2>&1 ||
    { tail -30 "$WORK/build.log" >&2; fail "could not emit WAT for apps/$pkg"; }
  [ -f "$wat" ] || fail "missing $wat"
  if grep -q 'wasi_snapshot_preview1' "$wat"; then
    python3 "$ROOT/tools/sanitize_operator_wat.py" "$wat" >> "$WORK/build.log" 2>&1 ||
      { tail -30 "$WORK/build.log" >&2; fail "could not sanitize $wat"; }
  fi
  if grep -Eq '^[[:space:]]*\(import ' "$wat"; then
    fail "apps/$pkg guest has an import section"
  fi
  [ -f "$wasm" ] || fail "missing $wasm"
}

wasm_is_import_free() {
  python3 - "$1" <<'PY'
import pathlib, sys
b = pathlib.Path(sys.argv[1]).read_bytes()
if b[:4] != b"\0asm":
    raise SystemExit(1)
i = 8
while i < len(b):
    sid = b[i]
    i += 1
    size = 0
    shift = 0
    while True:
        c = b[i]
        i += 1
        size |= (c & 0x7f) << shift
        shift += 7
        if not c & 0x80:
            break
    if sid == 2:
        raise SystemExit(1)
    i += size
PY
}

# Snapshot import-free copies of both guests; retry against concurrent rebuilds
# of the shared _build tree.
mkdir -p "$WORK/operators"
KEYFIELD="$WORK/operators/operator-keyfield.wasm"
SEQ="$WORK/operators/operator-sequence.wasm"
SEQ_WAT="$WORK/operators/operator-sequence.wat"
SNAPSHOT_OK=no
for _ in 1 2 3 4 5; do
  ensure_operator operator-keyfield
  ensure_operator operator-sequence
  cp "$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm" "$KEYFIELD" &&
    cp "$ROOT/_build/wasm/debug/build/apps/operator-sequence/operator-sequence.wasm" "$SEQ" &&
    cp "$ROOT/_build/wasm/debug/build/apps/operator-sequence/operator-sequence.wat" "$SEQ_WAT" ||
    continue
  if wasm_is_import_free "$KEYFIELD" && wasm_is_import_free "$SEQ" &&
    grep -Fq '(export "mf_op_state_apply"' "$SEQ_WAT" &&
    grep -Fq '(export "mf_op_watermark_abi_version"' "$SEQ_WAT" &&
    ! grep -Eq '^[[:space:]]*\(import ' "$SEQ_WAT"; then
    SNAPSHOT_OK=yes
    break
  fi
  sleep 0.5
done
[ "$SNAPSHOT_OK" = "yes" ] ||
  fail "could not snapshot import-free operator wasm artifacts (concurrent rebuild?)"

# ---------------------------------------------------------------------------
# Fixtures: configs and data
# ---------------------------------------------------------------------------
python3 - "$WORK" <<'PY'
import json, os, sys
W = sys.argv[1]

def wjson(name, obj):
    with open(os.path.join(W, name), "w", encoding="utf-8") as f:
        json.dump(obj, f)

def wjsonl(name, rows):
    with open(os.path.join(W, name), "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, separators=(",", ":")) + "\n")

def eq(field, value):
    return {"field": field, "op": "eq", "value": value}

def pred(field, op, value=None):
    d = {"field": field, "op": op}
    if value is not None:
        d["value"] = value
    return d

def step(where, capture=None):
    d = {"where": where}
    d["capture"] = [] if capture is None else capture
    return d

def cfg(steps, within=1000, late="reject", max_active=4,
        max_state_bytes=16384, time_field="ts", time_format="epoch_ms"):
    return {
        "time_field": time_field,
        "time_format": time_format,
        "within_ms": within,
        "late": late,
        "max_active": max_active,
        "max_state_bytes": max_state_bytes,
        "steps": steps,
    }

# Configs -------------------------------------------------------------------
wjson("cfg-pos.json", cfg([
    step([eq("event", "login")], ["user", "meta.region"]),
    step([eq("event", "purchase"), pred("amount", "gt", 100)],
         ["order_id", "amount", "missing.field"]),
]))
wjson("cfg-ov.json", cfg([
    step([eq("event", "A")], ["v"]),
    step([eq("event", "B")], ["v"]),
]))
wjson("cfg-rep.json", cfg([
    step([eq("event", "A")], ["v"]),
    step([eq("event", "A")], ["v"]),
], within=2000))
wjson("cfg-one.json", cfg([step([eq("event", "ping")], ["v"])]))
wjson("cfg-pred.json", cfg([
    step([
        pred("kind", "in", ["start", "begin"]),
        {"field": "blocked", "op": "not_exists"},
        pred("score", "ge", 1),
        pred("mode", "ne", "disabled"),
    ], ["kind"]),
    step([{"op": "any"}], ["kind"]),
    step([
        eq("kind", "end"),
        pred("code", "not_in", [500, 501]),
        pred("code", "lt", 500),
        pred("code", "le", 499),
        {"field": "note", "op": "exists"},
    ], ["kind"]),
]))
wjson("cfg-to.json", cfg([
    step([eq("event", "A")], ["v"]),
    step([eq("event", "B")], ["v"]),
]))
wjson("cfg-fin.json", cfg([
    step([eq("event", "A")], ["v"]),
    step([eq("event", "B")], ["v"]),
]))
wjson("cfg-iso.json", cfg([
    step([eq("event", "ping")], ["v"]),
], time_field="at", time_format="iso8601"))
wjson("cfg-wm.json", cfg([
    step([eq("event", "A")], []),
    step([eq("event", "B")], []),
], within=100))
wjson("cfg-in.json", cfg([step([eq("event", "A")], [])]))
wjson("cfg-iso-in.json", cfg([
    step([eq("event", "ping")], ["v"]),
], time_field="at", time_format="iso8601"))
wjson("cfg-empty.json", {})

rec_steps = [
    step([eq("event", "A")], ["user"]),
    step([eq("event", "B")], ["user"]),
]
wjson("cfg-rec.json", cfg(rec_steps))
wjson("cfg-rec-policy.json",
      cfg(rec_steps, late="drop", max_active=8))
wjson("cfg-rec-bad.json", cfg(rec_steps, within=1001))

late_steps = [
    step([eq("event", "A")], []),
    step([eq("event", "B")], []),
]
wjson("cfg-late-reject.json", cfg(late_steps, within=10000))
wjson("cfg-late-drop.json", cfg(late_steps, within=10000, late="drop"))

wjson("cfg-bound2.json", cfg([
    step([eq("event", "A")], ["v"]),
    step([eq("event", "B")], ["v"]),
], max_active=2))
wjson("cfg-bound3.json", cfg([
    step([eq("event", "A")], ["v"]),
    step([eq("event", "B")], ["v"]),
], max_active=3))
wjson("cfg-statecap.json", cfg([
    step([eq("event", "A")], ["blob"]),
    step([eq("event", "B")], ["blob"]),
], max_state_bytes=16384))
wjson("cfg-hostcap.json", cfg([
    step([eq("event", "A")], []),
    step([eq("event", "B")], []),
]))
wjson("cfg-m4.json", cfg([
    step([eq("event", "A")], ["v"]),
    step([eq("event", "B")], ["v"]),
], max_active=4))
wjson("cfg-m1.json", cfg([
    step([eq("event", "A")], ["v"]),
    step([eq("event", "B")], ["v"]),
], max_active=1))
wjson("cfg-det.json", cfg([
    step([eq("event", "A")], ["v"]),
    step([eq("event", "B")], ["v"]),
], within=500, max_active=4))

limit1 = cfg([{
    "where": [{"field": "f%d" % i, "op": "exists"} for i in range(8)],
    "capture": ["f%d" % i for i in range(8)],
}], max_active=64, max_state_bytes=262144)
wjson("cfg-limit1.json", limit1)
limit2 = cfg([
    step([eq("kind", "tick")], ["v"]) for _ in range(16)
], max_active=64, max_state_bytes=262144)
wjson("cfg-limit2.json", limit2)

# Data ----------------------------------------------------------------------
wjsonl("data-pos.jsonl", [
    {"g": "u1", "ts": 1000, "event": "login", "user": "alice",
     "meta": {"region": "eu"}},
    {"g": "u1", "ts": 1100, "event": "noise"},
    {"g": "u1", "ts": 2000, "event": "purchase", "amount": 150,
     "order_id": "o1"},
    {"g": "u2", "ts": 1000, "event": "login", "user": "bob"},
    {"g": "u2", "ts": 2500, "event": "purchase", "amount": 200,
     "order_id": "o2"},
    {"g": "u3", "ts": 3000, "event": "login", "user": "carol"},
    {"g": "u3", "ts": 3100, "event": "purchase", "amount": 50,
     "order_id": "o3"},
    {"g": "u4", "ts": 4000, "event": "login", "user": "dave"},
    {"g": "u4", "ts": 4400, "event": "purchase", "amount": 120},
])

wjsonl("data-ov.jsonl", [
    {"g": "u1", "ts": 1000, "event": "A", "v": 1},
    {"g": "u1", "ts": 1100, "event": "A", "v": 2},
    {"g": "u1", "ts": 1200, "event": "B", "v": 3},
    {"g": "u1", "ts": 1300, "event": "B", "v": 4},
])
wjsonl("data-rep.jsonl", [
    {"g": "u1", "ts": 1000, "event": "A", "v": 1},
    {"g": "u1", "ts": 2000, "event": "A", "v": 2},
    {"g": "u1", "ts": 3000, "event": "A", "v": 3},
])
wjsonl("data-one.jsonl", [
    {"g": "u1", "ts": 1000, "event": "ping", "v": 1},
    {"g": "u1", "ts": 1001, "event": "ping", "v": 2},
    {"g": "u1", "ts": 1002, "event": "other", "v": 3},
])

pred_rows = []
for g, end_code, end_note in [
    ("p1", 404, {"note": None}),
    ("p2", 404, {"note": "ok"}),
    ("p3", 404, {"note": "ok"}),
    ("p4", 404, {"note": "ok"}),
    ("p5", 404, {"note": "ok"}),
    ("p6", 500, {"note": "ok"}),
    ("p7", 600, {"note": "ok"}),
    ("p8", 404, {}),
    ("p9", 499, {"note": "ok"}),
]:
    start = {"g": g, "ts": 1000, "kind": "start", "score": 1, "mode": "on"}
    if g == "p2":
        start["kind"] = "begin"
    if g == "p3":
        start["blocked"] = True
    if g == "p4":
        start.pop("score", None)
    if g == "p5":
        start["mode"] = "disabled"
    pred_rows.append(start)
    pred_rows.append({"g": g, "ts": 1100, "kind": "mid"})
    end = {"g": g, "ts": 1200, "kind": "end", "code": end_code}
    end.update(end_note)
    pred_rows.append(end)
wjsonl("data-pred.jsonl", pred_rows)

wjsonl("data-to.jsonl", [
    {"g": "t1", "ts": 1000, "event": "A", "v": 1},
    {"g": "t1", "ts": 2001, "event": "z", "v": 0},
    {"g": "t1", "ts": 2002, "event": "B", "v": 2},
    {"g": "t1", "ts": 3000, "event": "A", "v": 3},
    {"g": "t1", "ts": 4000, "event": "B", "v": 4},
    {"g": "t2", "ts": 1000, "event": "A", "v": 5},
    {"g": "t2", "ts": 2001, "event": "B", "v": 6},
])
wjsonl("data-fin.jsonl", [
    {"g": "f1", "ts": 1000, "event": "A", "v": 1},
    {"g": "f2", "ts": 1000, "event": "A", "v": 1},
    {"g": "f2", "ts": 1200, "event": "B", "v": 2},
    {"g": "f3", "ts": 1000, "event": "A", "v": 1},
    {"g": "f3", "ts": 5000, "event": "B", "v": 2},
])
wjsonl("data-iso.jsonl", [
    {"g": "i1", "at": "2024-01-01T00:00:00.100Z", "event": "ping", "v": 1},
    {"g": "i1", "at": "2024-01-01T00:00:00.200Z", "event": "ping", "v": 2},
])
wjsonl("data-iso-bad.jsonl", [
    {"g": "i1", "at": "2024-01-01T00:00:00+02:00", "event": "ping", "v": 1},
])
wjsonl("data-wm.jsonl", [
    {"g": "w1", "ts": 1700000000000, "event": "A"},
])

wjsonl("data-rec1.jsonl", [
    {"g": "r1", "ts": 1000, "event": "A", "user": "a"},
    {"g": "r2", "ts": 1000, "event": "A", "user": "b"},
    {"g": "r2", "ts": 1100, "event": "B", "user": "c"},
    {"g": "r2", "ts": 1200, "event": "A", "user": "d"},
])
wjsonl("data-rec2.jsonl", [
    {"g": "r1", "ts": 1500, "event": "B", "user": "e"},
    {"g": "r2", "ts": 1600, "event": "B", "user": "f"},
])
wjsonl("data-rec3.jsonl", [
    {"g": "r1", "ts": 1700, "event": "A", "user": "g"},
])

wjsonl("data-late-reject.jsonl", [
    {"g": "r1", "ts": 1000, "event": "A"},
    {"g": "r1", "ts": 2000, "event": "B"},
    {"g": "r1", "ts": 5000, "event": "z"},
    {"g": "r1", "ts": 3000, "event": "A"},
])
wjsonl("data-late-drop.jsonl", [
    {"g": "d1", "ts": 1000, "event": "A"},
    {"g": "d1", "ts": 2000, "event": "B"},
    {"g": "d1", "ts": 5000, "event": "z"},
    {"g": "d1", "ts": 3000, "event": "A"},
    {"g": "d1", "ts": 6000, "event": "B"},
    {"g": "d1", "ts": 7000, "event": "A"},
    {"g": "d1", "ts": 8000, "event": "B"},
    {"g": "e1", "ts": 1000, "event": "A"},
    {"g": "e1", "ts": 1000, "event": "B"},
])

wjsonl("data-bounds.jsonl", [
    {"g": "m1", "ts": 1000, "event": "A", "v": 1},
    {"g": "m1", "ts": 1100, "event": "A", "v": 2},
    {"g": "m1", "ts": 1200, "event": "A", "v": 3},
    {"g": "m1", "ts": 1300, "event": "B", "v": 4},
])
wjsonl("data-m4.jsonl", [
    {"g": "p1", "ts": 1000, "event": "A", "v": 1},
    {"g": "p1", "ts": 1100, "event": "A", "v": 2},
])
wjsonl("data-m1.jsonl", [
    {"g": "p1", "ts": 1200, "event": "B", "v": 3},
])

blob = "x" * 20000
wjsonl("data-statecap-one.jsonl", [
    {"g": "z1", "ts": 1000, "event": "A", "blob": blob},
])
wjsonl("data-statecap-match.jsonl", [
    {"g": "z1", "ts": 1000, "event": "A", "blob": blob},
    {"g": "z1", "ts": 1100, "event": "B", "blob": "small"},
])
wjsonl("data-hostcap.jsonl", [
    {"g": "a", "ts": 1000, "event": "A"},
    {"g": "b", "ts": 1000, "event": "A"},
])

wjsonl("data-in-missing-key.jsonl", [
    {"ts": 1000, "event": "A"},
])
wjsonl("data-in-missing-time.jsonl", [
    {"g": "x", "event": "A"},
])
wjsonl("data-in-frac-time.jsonl", [
    {"g": "x", "ts": 1.5, "event": "A"},
])
wjsonl("data-in-neg-time.jsonl", [
    {"g": "x", "ts": -1, "event": "A"},
])

wjsonl("data-limit1.jsonl", [
    dict({"g": "l1", "ts": 1000},
         **{"f%d" % i: i for i in range(8)}),
])
wjsonl("data-limit2.jsonl", [
    {"g": "t1", "ts": i, "kind": "tick", "v": i} for i in range(16)
])

# Invalid configs -----------------------------------------------------------
base = cfg([step([eq("event", "x")], [])])
bad = {}
bad["no-steps"] = {"time_field": "ts", "within_ms": 1000}
bad["empty-steps"] = dict(base, steps=[])
bad["empty-time"] = dict(base, time_field="")
bad["missing-time"] = {k: v for k, v in base.items() if k != "time_field"}
bad["zero-within"] = dict(base, within_ms=0)
bad["fractional-within"] = dict(base, within_ms=1.5)
bad["bad-time-format"] = dict(base, time_format="unix_ms")
bad["bad-late"] = dict(base, late="ignore")
bad["max-active-zero"] = dict(base, max_active=0)
bad["max-active-high"] = dict(base, max_active=65)
bad["state-low"] = dict(base, max_state_bytes=8192)
bad["state-high"] = dict(base, max_state_bytes=262145)
bad["too-many-steps"] = dict(base, steps=[step([eq("event", "x")], [])] * 17)
bad["empty-where"] = dict(base, steps=[{"where": [], "capture": []}])
bad["too-many-preds"] = dict(base, steps=[step([eq("event", "x")] * 9, [])])
bad["unknown-root"] = dict(base, unexpected=True)
bad["unknown-step"] = dict(base, steps=[dict(step([eq("event", "x")], []), bogus=1)])
bad["unknown-pred"] = dict(base, steps=[step([dict(eq("event", "x"), bogus=1)], [])])
bad["unknown-op"] = dict(base, steps=[step([{"field": "event", "op": "bogus", "value": "x"}], [])])
bad["eq-object"] = dict(base, steps=[step([{"field": "event", "op": "eq", "value": {"x": 1}}], [])])
bad["lt-string"] = dict(base, steps=[step([{"field": "n", "op": "lt", "value": "5"}], [])])
bad["in-empty"] = dict(base, steps=[step([{"field": "n", "op": "in", "value": []}], [])])
bad["duplicate-capture"] = dict(base, steps=[step([eq("event", "x")], ["a", "a"])])
bad["bad-capture-path"] = dict(base, steps=[step([eq("event", "x")], ["a..b"])])
bad["too-many-captures"] = dict(base, steps=[step([eq("event", "x")], list("abcdefghi"))])
bad["steps-not-array"] = dict(base, steps="x")
bad["bad-time-path"] = dict(base, time_field="a..b")
bad["oversize"] = cfg([
    step([{"field": "event", "op": "eq", "value": "x" * 9000}], []),
])
for name, doc in bad.items():
    wjson("bad-%s.json" % name, doc)

with open(os.path.join(W, "bad-config-names.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(bad.keys()) + "\n")

# Tiny valid data for init-failure runs.
wjsonl("data-valid.jsonl", [
    {"g": "x", "ts": 1, "event": "x"},
])
PY

# write_spec <out> <pipeline-name> <data> <state-topic> <out-topic> <config>
#            [watermark-json]
write_spec() {
  local out="$1" name="$2" data="$3" state="$4" out_topic="$5" cfg="$6"
  local wm="${7:-}"
  python3 - "$out" "$name" "$data" "$state" "$out_topic" "$cfg" "$wm" \
    "$KEYFIELD" "$SEQ" <<'PY'
import json, sys
out, name, data, state, out_topic, cfg_path, wm, keyfield, seq = sys.argv[1:]
with open(cfg_path, encoding="utf-8") as f:
    config = json.load(f)
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": {"type": "file", "path": data},
        "topic": {"name": name + "-in"},
        "state": {"topic": state},
        "transforms": [
            {"type": "wasm", "module": keyfield, "config": {"field": "g"}},
            {"type": "wasm", "module": seq, "config": config},
        ],
        "sinks": [{"type": "stdout"}, {"type": "topic", "name": out_topic}],
    },
}
if wm:
    spec["spec"]["watermark"] = json.loads(wm)
with open(out, "w", encoding="utf-8") as f:
    json.dump(spec, f)
PY
}

# Like write_spec but no keyfield: the sequence operator sees the raw record
# key (empty for file records), so empty-key refusal can be exercised.
write_direct_spec() {
  local out="$1" name="$2" data="$3" state="$4" out_topic="$5" cfg="$6"
  python3 - "$out" "$name" "$data" "$state" "$out_topic" "$cfg" "$SEQ" <<'PY'
import json, sys
out, name, data, state, out_topic, cfg_path, seq = sys.argv[1:]
with open(cfg_path, encoding="utf-8") as f:
    config = json.load(f)
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": {"type": "file", "path": data},
        "topic": {"name": name + "-in"},
        "state": {"topic": state},
        "transforms": [
            {"type": "wasm", "module": seq, "config": config},
        ],
        "sinks": [{"type": "stdout"}, {"type": "topic", "name": out_topic}],
    },
}
with open(out, "w", encoding="utf-8") as f:
    json.dump(spec, f)
PY
}

read_topic() {
  "$EXE" consume --topic "$1" --from 0 --data-dir "$2" 2>/dev/null > "$3"
}

assert_topic_empty() {
  local label="$1" topic="$2" dir="$3"
  if read_topic "$topic" "$dir" "$WORK/empty-topic.tsv"; then
    [ ! -s "$WORK/empty-topic.tsv" ] ||
      { cat "$WORK/empty-topic.tsv" >&2; fail "$label: topic $topic is not empty"; }
  fi
}

expect_fail() {
  local label="$1" spec="$2" dir="$3" pattern="$4" out="$5" err="$6"
  if "$EXE" pipeline run --data-dir "$dir" --spec "$spec" > "$out" 2> "$err"; then
    fail "$label: pipeline unexpectedly succeeded"
  fi
  grep -Fq "$pattern" "$err" ||
    { tail -6 "$err" >&2; fail "$label: stderr does not name '$pattern'"; }
  [ ! -s "$out" ] || fail "$label: a failing batch still emitted records"
}

# ---------------------------------------------------------------------------
# 1. positive matching, captures, boundary, output key/timestamp
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-pos.json" "p177-pos" "$WORK/data-pos.jsonl" \
  "p177-pos-state" "p177-pos-out" "$WORK/cfg-pos.json"
"$EXE" pipeline run --data-dir "$WORK/d-pos" --spec "$WORK/spec-pos.json" \
  > "$WORK/out-pos.txt" 2> "$WORK/err-pos.txt" ||
  { tail -8 "$WORK/err-pos.txt" >&2; fail "1: positive pipeline failed"; }
read_topic "p177-pos-out" "$WORK/d-pos" "$WORK/out-pos.tsv" ||
  { tail -5 "$WORK/err-pos.txt" >&2; fail "1: could not read output topic"; }
read_topic "p177-pos-state" "$WORK/d-pos" "$WORK/state-pos.tsv" ||
  fail "1: could not read state topic"
python3 - "$WORK/out-pos.txt" "$WORK/out-pos.tsv" "$WORK/state-pos.tsv" <<'PY' || fail "1: positive matching/captures/boundary/output shape is wrong"
import json, sys
stdout = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
topic = []
for line in open(sys.argv[2], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        topic.append((p[2], int(p[1]), json.loads(p[3])))
want = [
    {"schema": "moonflux.sequence.match.v1", "group": "u1", "seq": 1,
     "first_ts": 1000, "last_ts": 2000,
     "steps": [
         {"step": 0, "ts": 1000, "fields": {"user": "alice", "meta.region": "eu"}},
         {"step": 1, "ts": 2000, "fields": {"order_id": "o1", "amount": 150,
                                             "missing.field": None}},
     ]},
    {"schema": "moonflux.sequence.match.v1", "group": "u4", "seq": 1,
     "first_ts": 4000, "last_ts": 4400,
     "steps": [
         {"step": 0, "ts": 4000, "fields": {"user": "dave", "meta.region": None}},
         {"step": 1, "ts": 4400, "fields": {"order_id": None, "amount": 120,
                                             "missing.field": None}},
     ]},
]
assert stdout == want, stdout
assert [(k, ts) for k, ts, _ in topic] == [("u1", 2000), ("u4", 4400)], topic
assert [v for _, _, v in topic] == want, topic
latest = {}
for line in open(sys.argv[3], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        latest[p[2].rsplit("/", 1)[-1]] = json.loads(p[3])
assert latest["u1"]["seq"] == 1 and latest["u1"]["attempts"] == [], latest["u1"]
assert latest["u2"]["expired"] == 1 and latest["u2"]["attempts"] == [], latest["u2"]
assert latest["u3"]["seq"] == 0 and len(latest["u3"]["attempts"]) == 1, latest["u3"]
assert latest["u4"]["seq"] == 1 and latest["u4"]["attempts"] == [], latest["u4"]
PY
pass "1. group isolation, dotted capture, missing capture -> null, inclusive boundary (1000..2000), exact output key/timestamp and state counters are correct"

# ---------------------------------------------------------------------------
# 2a. overlapping starts: all matches, oldest first, shared completing event
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-ov.json" "p177-ov" "$WORK/data-ov.jsonl" \
  "p177-ov-state" "p177-ov-out" "$WORK/cfg-ov.json"
"$EXE" pipeline run --data-dir "$WORK/d-ov" --spec "$WORK/spec-ov.json" \
  > "$WORK/out-ov.txt" 2> "$WORK/err-ov.txt" ||
  { tail -8 "$WORK/err-ov.txt" >&2; fail "2a: overlap pipeline failed"; }
read_topic "p177-ov-out" "$WORK/d-ov" "$WORK/out-ov.tsv" || fail "2a: could not read output"
python3 - "$WORK/out-ov.txt" "$WORK/out-ov.tsv" <<'PY' || fail "2a: overlapping starts did not produce all matches in oldest-first order"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
want = [
    {"schema": "moonflux.sequence.match.v1", "group": "u1", "seq": 1,
     "first_ts": 1000, "last_ts": 1200,
     "steps": [{"step": 0, "ts": 1000, "fields": {"v": 1}},
               {"step": 1, "ts": 1200, "fields": {"v": 3}}]},
    {"schema": "moonflux.sequence.match.v1", "group": "u1", "seq": 2,
     "first_ts": 1100, "last_ts": 1200,
     "steps": [{"step": 0, "ts": 1100, "fields": {"v": 2}},
               {"step": 1, "ts": 1200, "fields": {"v": 3}}]},
]
assert rows == want, rows
topic = [line.rstrip("\n").split("\t") for line in open(sys.argv[2], encoding="utf-8") if line.strip()]
assert [(p[2], int(p[1])) for p in topic] == [("u1", 1200), ("u1", 1200)], topic
PY
pass "2a. two active A attempts both complete on one shared B: seq 1 then seq 2 (oldest first), key u1, timestamp 1200"

# ---------------------------------------------------------------------------
# 2b. repeated steps: A A consumes two distinct events; no A1/A3 skip match
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-rep.json" "p177-rep" "$WORK/data-rep.jsonl" \
  "p177-rep-state" "p177-rep-out" "$WORK/cfg-rep.json"
"$EXE" pipeline run --data-dir "$WORK/d-rep" --spec "$WORK/spec-rep.json" \
  > "$WORK/out-rep.txt" 2> "$WORK/err-rep.txt" ||
  { tail -8 "$WORK/err-rep.txt" >&2; fail "2b: repeated-step pipeline failed"; }
read_topic "p177-rep-state" "$WORK/d-rep" "$WORK/state-rep.tsv" || fail "2b: could not read state"
python3 - "$WORK/out-rep.txt" "$WORK/state-rep.tsv" <<'PY' || fail "2b: repeated-step semantics (one event per step) are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [(r["seq"], r["first_ts"], r["last_ts"]) for r in rows] == [(1, 1000, 2000), (2, 2000, 3000)], rows
latest = {}
for line in open(sys.argv[2], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        latest[p[2].rsplit("/", 1)[-1]] = json.loads(p[3])
st = latest["u1"]
assert st["seq"] == 2, st
assert len(st["attempts"]) == 1 and [e["t"] for e in st["attempts"][0]["ev"]] == [3000], st
PY
pass "2b. A A emits (1000,2000) and (2000,3000); A3 starts a fresh attempt; no (1000,3000) skip match"

# ---------------------------------------------------------------------------
# 2c. one-step pattern emits immediately and stores no attempt
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-one.json" "p177-one" "$WORK/data-one.jsonl" \
  "p177-one-state" "p177-one-out" "$WORK/cfg-one.json"
"$EXE" pipeline run --data-dir "$WORK/d-one" --spec "$WORK/spec-one.json" \
  > "$WORK/out-one.txt" 2> "$WORK/err-one.txt" ||
  { tail -8 "$WORK/err-one.txt" >&2; fail "2c: one-step pipeline failed"; }
read_topic "p177-one-state" "$WORK/d-one" "$WORK/state-one.tsv" || fail "2c: could not read state"
python3 - "$WORK/out-one.txt" "$WORK/state-one.tsv" <<'PY' || fail "2c: one-step pattern semantics are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [(r["seq"], r["first_ts"], r["last_ts"]) for r in rows] == [(1, 1000, 1000), (2, 1001, 1001)], rows
latest = {}
for line in open(sys.argv[2], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        latest[p[2].rsplit("/", 1)[-1]] = json.loads(p[3])
assert latest["u1"]["seq"] == 2 and latest["u1"]["attempts"] == [], latest["u1"]
PY
pass "2c. one-step pattern emits on each matching event (seq 1,2) and stores no active attempt"

# ---------------------------------------------------------------------------
# 2d. scalar predicate set + wildcard + negative/missing semantics
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-pred.json" "p177-pred" "$WORK/data-pred.jsonl" \
  "p177-pred-state" "p177-pred-out" "$WORK/cfg-pred.json"
"$EXE" pipeline run --data-dir "$WORK/d-pred" --spec "$WORK/spec-pred.json" \
  > "$WORK/out-pred.txt" 2> "$WORK/err-pred.txt" ||
  { tail -8 "$WORK/err-pred.txt" >&2; fail "2d: predicate pipeline failed"; }
python3 - "$WORK/out-pred.txt" <<'PY' || fail "2d: predicate semantics are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [r["group"] for r in rows] == ["p1", "p2", "p9"], rows
assert [r["steps"][0]["fields"]["kind"] for r in rows] == ["start", "begin", "start"], rows
assert [r["steps"][1]["fields"]["kind"] for r in rows] == ["mid", "mid", "mid"], rows
assert [r["steps"][2]["fields"]["kind"] for r in rows] == ["end", "end", "end"], rows
assert all(r["seq"] == 1 and r["first_ts"] == 1000 and r["last_ts"] == 1200 for r in rows), rows
PY
pass "2d. in/not_in/ge/lt/le/ne/exists/not_exists/any: p1 (null note exists) and p2 (begin) and p9 (le boundary) match; missing score, blocked start, disabled mode, bad codes and missing note do not"

# ---------------------------------------------------------------------------
# 3. timeout: expiry is counted; exact boundary allowed; too-late B cannot match
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-to.json" "p177-to" "$WORK/data-to.jsonl" \
  "p177-to-state" "p177-to-out" "$WORK/cfg-to.json"
"$EXE" pipeline run --data-dir "$WORK/d-to" --spec "$WORK/spec-to.json" \
  > "$WORK/out-to.txt" 2> "$WORK/err-to.txt" ||
  { tail -8 "$WORK/err-to.txt" >&2; fail "3: timeout pipeline failed"; }
read_topic "p177-to-state" "$WORK/d-to" "$WORK/state-to.tsv" || fail "3: could not read state"
python3 - "$WORK/out-to.txt" "$WORK/state-to.tsv" <<'PY' || fail "3: timeout/expiry semantics are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [(r["group"], r["seq"], r["first_ts"], r["last_ts"]) for r in rows] == [("t1", 1, 3000, 4000)], rows
latest = {}
for line in open(sys.argv[2], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        latest[p[2].rsplit("/", 1)[-1]] = json.loads(p[3])
for g in ("t1", "t2"):
    assert latest[g]["expired"] == 1 and latest[g]["attempts"] == [], (g, latest[g])
assert latest["t1"]["seq"] == 1, latest["t1"]
PY
pass "3. t1's A expires on noise at 2001 and later matches 3000..4000 exactly at within_ms; t2's B at 1001 is too late and cannot complete; expired=1 per group"

# ---------------------------------------------------------------------------
# 4. EOF finish: open attempts counted/cleared, no timeout output
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-fin.json" "p177-fin" "$WORK/data-fin.jsonl" \
  "p177-fin-state" "p177-fin-out" "$WORK/cfg-fin.json" '{"eof_flush":true}'
"$EXE" pipeline run --data-dir "$WORK/d-fin" --spec "$WORK/spec-fin.json" \
  > "$WORK/out-fin.txt" 2> "$WORK/err-fin.txt" ||
  { tail -8 "$WORK/err-fin.txt" >&2; fail "4: finish pipeline failed"; }
read_topic "p177-fin-state" "$WORK/d-fin" "$WORK/state-fin.tsv" || fail "4: could not read state"
python3 - "$WORK/out-fin.txt" "$WORK/state-fin.tsv" <<'PY' || fail "4: EOF finish semantics are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [(r["group"], r["seq"], r["first_ts"], r["last_ts"]) for r in rows] == [("f2", 1, 1000, 1200)], rows
latest = {}
for line in open(sys.argv[2], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        latest[p[2].rsplit("/", 1)[-1]] = json.loads(p[3])
assert latest["f1"]["expired"] == 1 and latest["f1"]["attempts"] == [], latest["f1"]
assert latest["f2"]["expired"] == 0 and latest["f2"]["seq"] == 1 and latest["f2"]["attempts"] == [], latest["f2"]
assert latest["f3"]["expired"] == 1 and latest["f3"]["attempts"] == [], latest["f3"]
PY
pass "4. EOF finish clears f1's open attempt and counts expired=1; f2's completed match survives; f3 expired by later B; no timeout records emitted"

# ---------------------------------------------------------------------------
# 5a. late=reject: whole batch fails, including a match earlier in the batch
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-late-reject.json" "p177-late-reject" "$WORK/data-late-reject.jsonl" \
  "p177-late-reject-state" "p177-late-reject-out" "$WORK/cfg-late-reject.json"
expect_fail "5a" "$WORK/spec-late-reject.json" "$WORK/d-late-reject" \
  "late=reject" "$WORK/out-late-reject.txt" "$WORK/err-late-reject.txt"
grep -Fq "late record for group" "$WORK/err-late-reject.txt" ||
  { tail -5 "$WORK/err-late-reject.txt" >&2; fail "5a: refusal does not name the late record"; }
assert_topic_empty "5a out" "p177-late-reject-out" "$WORK/d-late-reject"
assert_topic_empty "5a state" "p177-late-reject-state" "$WORK/d-late-reject"
pass "5a. late=reject refuses the batch by name; earlier valid match is not delivered and no state is written"

# ---------------------------------------------------------------------------
# 5b. late=drop: skip + count; equal timestamps are ordered by arrival
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-late-drop.json" "p177-late-drop" "$WORK/data-late-drop.jsonl" \
  "p177-late-drop-state" "p177-late-drop-out" "$WORK/cfg-late-drop.json"
"$EXE" pipeline run --data-dir "$WORK/d-late-drop" --spec "$WORK/spec-late-drop.json" \
  > "$WORK/out-late-drop.txt" 2> "$WORK/err-late-drop.txt" ||
  { tail -8 "$WORK/err-late-drop.txt" >&2; fail "5b: late=drop pipeline failed"; }
read_topic "p177-late-drop-state" "$WORK/d-late-drop" "$WORK/state-late-drop.tsv" ||
  fail "5b: could not read state"
python3 - "$WORK/out-late-drop.txt" "$WORK/state-late-drop.tsv" <<'PY' || fail "5b: late=drop or equal-timestamp semantics are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [(r["group"], r["seq"], r["first_ts"], r["last_ts"]) for r in rows] == [
    ("d1", 1, 1000, 2000), ("d1", 2, 7000, 8000), ("e1", 1, 1000, 1000)
], rows
latest = {}
for line in open(sys.argv[2], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        latest[p[2].rsplit("/", 1)[-1]] = json.loads(p[3])
assert latest["d1"]["late_dropped"] == 1 and latest["d1"]["seq"] == 2, latest["d1"]
assert latest["e1"]["late_dropped"] == 0 and latest["e1"]["seq"] == 1, latest["e1"]
PY
pass "5b. late=drop skips the out-of-order A, counts late_dropped=1, later sequence still matches; equal timestamps A@1000/B@1000 match in arrival order"

# ---------------------------------------------------------------------------
# 6a. invalid configs rejected at init; empty {} accepted at init but refused
#     by name at apply
# ---------------------------------------------------------------------------
BAD_COUNT=0
while IFS= read -r name; do
  [ -n "$name" ] || continue
  BAD_COUNT=$((BAD_COUNT + 1))
  write_spec "$WORK/spec-bad-$name.json" "p177-bad-$name" "$WORK/data-valid.jsonl" \
    "p177-bad-$name-state" "p177-bad-$name-out" "$WORK/bad-$name.json"
  expect_fail "6a.$name" "$WORK/spec-bad-$name.json" "$WORK/d-bad-$name" \
    "operator rejected its config" "$WORK/out-bad-$name.txt" "$WORK/err-bad-$name.txt"
done < "$WORK/bad-config-names.txt"
write_spec "$WORK/spec-empty.json" "p177-empty" "$WORK/data-valid.jsonl" \
  "p177-empty-state" "p177-empty-out" "$WORK/cfg-empty.json"
expect_fail "6a.empty" "$WORK/spec-empty.json" "$WORK/d-empty" \
  "sequence is not configured" "$WORK/out-empty.txt" "$WORK/err-empty.txt"
pass "6a. all $BAD_COUNT invalid configs (steps/where/limits/unknown keys/ops/types/captures/oversize) rejected at init; empty {} accepted by init and refused at apply with a named unconfigured error"

# ---------------------------------------------------------------------------
# 6b. invalid input: missing key, missing/bad event time; ISO-8601 valid + non-Z
# ---------------------------------------------------------------------------
write_direct_spec "$WORK/spec-in-key.json" "p177-in-key" "$WORK/data-in-missing-key.jsonl" \
  "p177-in-key-state" "p177-in-key-out" "$WORK/cfg-in.json"
expect_fail "6b.key" "$WORK/spec-in-key.json" "$WORK/d-in-key" \
  "needs a key on every record" "$WORK/out-in-key.txt" "$WORK/err-in-key.txt"

for name in missing-time frac-time neg-time; do
  write_spec "$WORK/spec-in-$name.json" "p177-in-$name" "$WORK/data-in-$name.jsonl" \
    "p177-in-$name-state" "p177-in-$name-out" "$WORK/cfg-in.json"
done
expect_fail "6b.missing-time" "$WORK/spec-in-missing-time.json" "$WORK/d-in-missing-time" \
  "event-time field ts is missing" "$WORK/out-in-missing-time.txt" "$WORK/err-in-missing-time.txt"
expect_fail "6b.frac-time" "$WORK/spec-in-frac-time.json" "$WORK/d-in-frac-time" \
  "whole epoch milliseconds" "$WORK/out-in-frac-time.txt" "$WORK/err-in-frac-time.txt"
expect_fail "6b.neg-time" "$WORK/spec-in-neg-time.json" "$WORK/d-in-neg-time" \
  "non-negative whole epoch milliseconds" "$WORK/out-in-neg-time.txt" "$WORK/err-in-neg-time.txt"

write_spec "$WORK/spec-iso.json" "p177-iso" "$WORK/data-iso.jsonl" \
  "p177-iso-state" "p177-iso-out" "$WORK/cfg-iso.json"
"$EXE" pipeline run --data-dir "$WORK/d-iso" --spec "$WORK/spec-iso.json" \
  > "$WORK/out-iso.txt" 2> "$WORK/err-iso.txt" ||
  { tail -8 "$WORK/err-iso.txt" >&2; fail "6b: ISO pipeline failed"; }
python3 - "$WORK/out-iso.txt" <<'PY' || fail "6b: ISO-8601 event times are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [(r["seq"], r["first_ts"], r["last_ts"]) for r in rows] == [
    (1, 1704067200100, 1704067200100), (2, 1704067200200, 1704067200200)
], rows
PY
write_spec "$WORK/spec-iso-bad.json" "p177-iso-bad" "$WORK/data-iso-bad.jsonl" \
  "p177-iso-bad-state" "p177-iso-bad-out" "$WORK/cfg-iso-in.json"
expect_fail "6b.iso-non-z" "$WORK/spec-iso-bad.json" "$WORK/d-iso-bad" \
  "ending in Z" "$WORK/out-iso-bad.txt" "$WORK/err-iso-bad.txt"
pass "6b. missing key, missing/fractional/negative event times and non-Z ISO text refused; UTC ISO-8601 event times convert to exact epoch milliseconds"

# ---------------------------------------------------------------------------
# 7. state recovery, seq continuity, policy-only changes, signature mismatch,
#    unknown state version
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-rec1.json" "p177-rec" "$WORK/data-rec1.jsonl" \
  "p177-rec-state" "p177-rec-out1" "$WORK/cfg-rec.json"
"$EXE" pipeline run --data-dir "$WORK/d-rec" --spec "$WORK/spec-rec1.json" \
  > "$WORK/out-rec1.txt" 2> "$WORK/err-rec1.txt" ||
  { tail -8 "$WORK/err-rec1.txt" >&2; fail "7: first recovery run failed"; }
read_topic "p177-rec-state" "$WORK/d-rec" "$WORK/state-rec1.tsv" || fail "7: could not read state after run 1"
python3 - "$WORK/out-rec1.txt" "$WORK/state-rec1.tsv" <<'PY' || fail "7: state before restart is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [(r["group"], r["seq"], r["first_ts"], r["last_ts"]) for r in rows] == [("r2", 1, 1000, 1100)], rows
latest = {}
for line in open(sys.argv[2], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        latest[p[2].rsplit("/", 1)[-1]] = json.loads(p[3])
assert len(latest["r1"]["attempts"]) == 1 and latest["r1"]["seq"] == 0, latest["r1"]
assert len(latest["r2"]["attempts"]) == 1 and latest["r2"]["seq"] == 1, latest["r2"]
PY

write_spec "$WORK/spec-rec2.json" "p177-rec" "$WORK/data-rec2.jsonl" \
  "p177-rec-state" "p177-rec-out2" "$WORK/cfg-rec-policy.json"
"$EXE" pipeline run --data-dir "$WORK/d-rec" --spec "$WORK/spec-rec2.json" \
  > "$WORK/out-rec2.txt" 2> "$WORK/err-rec2.txt" ||
  { tail -8 "$WORK/err-rec2.txt" >&2; fail "7: second recovery run failed"; }
python3 - "$WORK/out-rec2.txt" <<'PY' || fail "7: cross-run matches / seq continuity are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [(r["group"], r["seq"], r["first_ts"], r["last_ts"]) for r in rows] == [
    ("r1", 1, 1000, 1500), ("r2", 2, 1200, 1600)
], rows
PY
read_topic "p177-rec-state" "$WORK/d-rec" "$WORK/state-rec2.tsv" ||
  fail "7: could not read state after run 2"
STATE_REC2_COUNT=$(grep -c . "$WORK/state-rec2.tsv" || true)
pass "7a. process restart recovered open attempts and seq; r1 matched (1000,1500) seq 1 and r2 matched (1200,1600) seq 2; policy-only late/max_active changes were accepted (not in signature)"

write_spec "$WORK/spec-rec-bad.json" "p177-rec" "$WORK/data-rec3.jsonl" \
  "p177-rec-state" "p177-rec-out3" "$WORK/cfg-rec-bad.json"
expect_fail "7b" "$WORK/spec-rec-bad.json" "$WORK/d-rec" \
  "written for a different configuration" "$WORK/out-rec3.txt" "$WORK/err-rec3.txt"
read_topic "p177-rec-state" "$WORK/d-rec" "$WORK/state-rec3.tsv" ||
  fail "7b: could not read state after mismatch"
STATE_REC3_COUNT=$(grep -c . "$WORK/state-rec3.tsv" || true)
[ "$STATE_REC2_COUNT" = "$STATE_REC3_COUNT" ] ||
  fail "7b: configuration-mismatch refusal wrote state ($STATE_REC2_COUNT -> $STATE_REC3_COUNT)"

# Append a v2 state value for r1, then replay: the strict parser must refuse
# the unknown encoding version instead of reinterpreting it.
R1_KEY=$(python3 - "$WORK/state-rec3.tsv" <<'PY'
import sys
for line in open(sys.argv[1], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        if p[2].endswith("/r1"):
            print(p[2])
            break
PY
)
[ -n "$R1_KEY" ] || fail "7c: could not find r1 physical state key"
printf '%s\n' '{"v":4}' > "$WORK/badstate.jsonl"
"$EXE" produce --topic p177-rec-state --file "$WORK/badstate.jsonl" --key "$R1_KEY" \
  --data-dir "$WORK/d-rec" > "$WORK/produce-state.out" 2> "$WORK/produce-state.err" ||
  { cat "$WORK/produce-state.err" >&2; fail "7c: could not append v2 state"; }
write_spec "$WORK/spec-rec-version.json" "p177-rec" "$WORK/data-rec2.jsonl" \
  "p177-rec-state" "p177-rec-out4" "$WORK/cfg-rec.json"
expect_fail "7c" "$WORK/spec-rec-version.json" "$WORK/d-rec" \
  "unknown sequence state version 4" "$WORK/out-rec4.txt" "$WORK/err-rec4.txt"
pass "7b. semantic config change refused by name with zero output and no state overwrite; 7c. unknown state version 3 refused by name"

# ---------------------------------------------------------------------------
# 8. bounds/refusal
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-bound2.json" "p177-bound" "$WORK/data-bounds.jsonl" \
  "p177-bound-state" "p177-bound-out" "$WORK/cfg-bound2.json"
expect_fail "8a" "$WORK/spec-bound2.json" "$WORK/d-bound-bad" \
  "active attempt limit max_active=2" "$WORK/out-bound-bad.txt" "$WORK/err-bound-bad.txt"
grep -Fq "refusing rather than evicting" "$WORK/err-bound-bad.txt" ||
  fail "8a: max_active refusal is not explicit"
assert_topic_empty "8a state" "p177-bound-state" "$WORK/d-bound-bad"
assert_topic_empty "8a out" "p177-bound-out" "$WORK/d-bound-bad"

write_spec "$WORK/spec-bound3.json" "p177-bound" "$WORK/data-bounds.jsonl" \
  "p177-bound-state" "p177-bound-out" "$WORK/cfg-bound3.json"
"$EXE" pipeline run --data-dir "$WORK/d-bound-good" --spec "$WORK/spec-bound3.json" \
  > "$WORK/out-bound-good.txt" 2> "$WORK/err-bound-good.txt" ||
  { tail -8 "$WORK/err-bound-good.txt" >&2; fail "8a: raise-limit pipeline failed"; }
python3 - "$WORK/out-bound-good.txt" <<'PY' || fail "8a: raising max_active did not yield all three matches"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert [(r["seq"], r["first_ts"], r["last_ts"]) for r in rows] == [(1, 1000, 1300), (2, 1100, 1300), (3, 1200, 1300)], rows
PY
pass "8a. max_active=2 overflow refused explicitly with no output/state; raising to 3 replayed to three oldest-first matches"

write_spec "$WORK/spec-statecap-one.json" "p177-statecap-one" "$WORK/data-statecap-one.jsonl" \
  "p177-statecap-one-state" "p177-statecap-one-out" "$WORK/cfg-statecap.json"
expect_fail "8b.state" "$WORK/spec-statecap-one.json" "$WORK/d-statecap-one" \
  "exceeding max_state_bytes 16384" "$WORK/out-statecap-one.txt" "$WORK/err-statecap-one.txt"
grep -Fq "state would be" "$WORK/err-statecap-one.txt" ||
  fail "8b: state-size refusal does not name the state path"
assert_topic_empty "8b.state state" "p177-statecap-one-state" "$WORK/d-statecap-one"

write_spec "$WORK/spec-statecap-match.json" "p177-statecap-match" "$WORK/data-statecap-match.jsonl" \
  "p177-statecap-match-state" "p177-statecap-match-out" "$WORK/cfg-statecap.json"
expect_fail "8b.match" "$WORK/spec-statecap-match.json" "$WORK/d-statecap-match" \
  "match for group 'z1'" "$WORK/out-statecap-match.txt" "$WORK/err-statecap-match.txt"
grep -Fq "exceeding max_state_bytes 16384" "$WORK/err-statecap-match.txt" ||
  fail "8b: match-size refusal does not name max_state_bytes"
assert_topic_empty "8b.match state" "p177-statecap-match-state" "$WORK/d-statecap-match"
pass "8b. oversized captured payload refused by name at both the state value (open attempt) and the emitted match; no output/state written"

write_spec "$WORK/spec-hostcap.json" "p177-hostcap" "$WORK/data-hostcap.jsonl" \
  "p177-hostcap-state" "p177-hostcap-out" "$WORK/cfg-hostcap.json"
if MOONFLUX_STATE_KEYS=1 "$EXE" pipeline run --data-dir "$WORK/d-hostcap" \
  --spec "$WORK/spec-hostcap.json" > "$WORK/out-hostcap.txt" 2> "$WORK/err-hostcap.txt"; then
  fail "8c: host state view key cap was not enforced"
fi
grep -Fq "state view is full" "$WORK/err-hostcap.txt" ||
  { tail -6 "$WORK/err-hostcap.txt" >&2; fail "8c: host refusal is not named"; }
grep -Fq "no state was written" "$WORK/err-hostcap.txt" || fail "8c: host refusal omits no-state-written"
[ ! -s "$WORK/out-hostcap.txt" ] || fail "8c: host cap refusal still emitted records"
assert_topic_empty "8c state" "p177-hostcap-state" "$WORK/d-hostcap"
pass "8c. host MOONFLUX_STATE_KEYS=1 refused two new group states before writing (no state/output)"

write_spec "$WORK/spec-m4.json" "p177-m4" "$WORK/data-m4.jsonl" \
  "p177-m4-state" "p177-m4-out" "$WORK/cfg-m4.json"
"$EXE" pipeline run --data-dir "$WORK/d-m4" --spec "$WORK/spec-m4.json" \
  > "$WORK/out-m4.txt" 2> "$WORK/err-m4.txt" ||
  { tail -8 "$WORK/err-m4.txt" >&2; fail "8d: m4 setup run failed"; }
M4_COUNT=$(read_topic "p177-m4-state" "$WORK/d-m4" "$WORK/state-m4.tsv" && grep -c . "$WORK/state-m4.tsv" || true)
write_spec "$WORK/spec-m1.json" "p177-m4" "$WORK/data-m1.jsonl" \
  "p177-m4-state" "p177-m4-out2" "$WORK/cfg-m1.json"
expect_fail "8d" "$WORK/spec-m1.json" "$WORK/d-m4" \
  "active attempts, exceeding max_active 1" "$WORK/out-m1.txt" "$WORK/err-m1.txt"
grep -Fq "different configuration" "$WORK/err-m1.txt" &&
  fail "8d: policy-only max_active change was treated as a signature mismatch"
read_topic "p177-m4-state" "$WORK/d-m4" "$WORK/state-m4b.tsv" || fail "8d: could not reread state"
M4_COUNT2=$(grep -c . "$WORK/state-m4b.tsv" || true)
[ "$M4_COUNT" = "$M4_COUNT2" ] || fail "8d: refusal wrote state ($M4_COUNT -> $M4_COUNT2)"
pass "8d. lowering max_active below two stored attempts is refused by name (not a signature mismatch) and leaves state untouched"

# ---------------------------------------------------------------------------
# 9. explicit host idle watermark expires an open attempt (no output)
# ---------------------------------------------------------------------------
mkdir -p "$WORK/d-wm"
"$EXE" produce --topic p177-wm-in --file "$WORK/data-wm.jsonl" \
  --data-dir "$WORK/d-wm" > "$WORK/produce-wm.out" 2> "$WORK/produce-wm.err" ||
  { cat "$WORK/produce-wm.err" >&2; fail "9: could not produce watermark test input"; }
write_spec "$WORK/spec-wm.json" "p177-wm" "$WORK/data-wm.jsonl" \
  "p177-wm-state" "p177-wm-out" "$WORK/cfg-wm.json" '{"idle_ms":200}'
python3 - "$WORK/spec-wm.json" <<'PY'
import json, sys
p = sys.argv[1]
with open(p, encoding="utf-8") as f:
    s = json.load(f)
s["spec"]["source"] = {"type": "topic", "name": "p177-wm-in", "from": "beginning"}
s["spec"]["topic"]["name"] = "p177-wm-in"
with open(p, "w", encoding="utf-8") as f:
    json.dump(s, f)
PY
"$EXE" pipeline run --data-dir "$WORK/d-wm" --spec "$WORK/spec-wm.json" \
  > "$WORK/out-wm.txt" 2> "$WORK/err-wm.txt" &
RUN_PID=$!
WM_FOUND=no
for _ in $(seq 1 100); do
  if read_topic "p177-wm-state" "$WORK/d-wm" "$WORK/state-wm.tsv" &&
    [ -s "$WORK/state-wm.tsv" ] &&
    tail -1 "$WORK/state-wm.tsv" | grep -q '"expired":1'; then
    WM_FOUND=yes
    break
  fi
  sleep 0.1
done
kill -TERM "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
[ "$WM_FOUND" = "yes" ] ||
  { tail -10 "$WORK/err-wm.txt" >&2; fail "9: idle watermark did not expire the open attempt"; }
[ ! -s "$WORK/out-wm.txt" ] || fail "9: timeout unexpectedly emitted a match record"
python3 - "$WORK/state-wm.tsv" <<'PY' || fail "9: watermark state is wrong"
import json, sys
latest = None
for line in open(sys.argv[1], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        latest = json.loads(p[3])
assert latest is not None and latest["expired"] == 1 and latest["attempts"] == [], latest
assert latest["wm"] > 1700000000000, latest
PY
pass "9. host idle watermark raised wm past the attempt deadline, expired=1 and attempts cleared; timeout emitted no record"

# ---------------------------------------------------------------------------
# 10. determinism across fresh runs / host batch sizes; guest structure
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-det.json" "p177-det" "$WORK/data-ov.jsonl" \
  "p177-det-state" "p177-det-out" "$WORK/cfg-det.json"
"$EXE" pipeline run --data-dir "$WORK/d-det-a" --spec "$WORK/spec-det.json" \
  > "$WORK/out-det-a.txt" 2> "$WORK/err-det-a.txt" ||
  { tail -8 "$WORK/err-det-a.txt" >&2; fail "10: determinism run A failed"; }
MOONFLUX_OP_BATCH_RECORDS=1 "$EXE" pipeline run --data-dir "$WORK/d-det-b" \
  --spec "$WORK/spec-det.json" > "$WORK/out-det-b.txt" 2> "$WORK/err-det-b.txt" ||
  { tail -8 "$WORK/err-det-b.txt" >&2; fail "10: determinism run B failed"; }
cmp -s "$WORK/out-det-a.txt" "$WORK/out-det-b.txt" ||
  { diff -u "$WORK/out-det-a.txt" "$WORK/out-det-b.txt" >&2; fail "10: output differs across fresh dirs / batch sizes"; }
read_topic "p177-det-out" "$WORK/d-det-a" "$WORK/out-det-a.tsv" || fail "10: could not read det output A"
read_topic "p177-det-out" "$WORK/d-det-b" "$WORK/out-det-b.tsv" || fail "10: could not read det output B"
read_topic "p177-det-state" "$WORK/d-det-a" "$WORK/state-det-a.tsv" || fail "10: could not read det state A"
read_topic "p177-det-state" "$WORK/d-det-b" "$WORK/state-det-b.tsv" || fail "10: could not read det state B"
python3 - "$WORK/out-det-a.tsv" "$WORK/out-det-b.tsv" "$WORK/state-det-a.tsv" "$WORK/state-det-b.tsv" <<'PY' || fail "10: output topic or state differs across runs"
import json, sys
def topic(path):
    out = []
    for line in open(path, encoding="utf-8"):
        if line.strip():
            p = line.rstrip("\n").split("\t")
            out.append((p[2], int(p[1]), json.loads(p[3])))
    return out
def states(path):
    out = {}
    for line in open(path, encoding="utf-8"):
        if line.strip():
            p = line.rstrip("\n").split("\t")
            out[p[2]] = json.loads(p[3])
    return out
assert topic(sys.argv[1]) == topic(sys.argv[2]), "output topic differs"
assert states(sys.argv[3]) == states(sys.argv[4]), "state differs"
PY

for sym in mf_op_abi_version mf_op_alloc_input mf_op_init mf_op_process \
  mf_op_output_len mf_op_last_status mf_op_last_error \
  mf_op_state_abi_version mf_op_state_apply mf_op_watermark_abi_version; do
  grep -Fq "(export \"$sym\"" "$SEQ_WAT" || fail "10: operator wasm is missing export $sym"
done
if grep -Eq '^[[:space:]]*\(import ' "$SEQ_WAT"; then
  fail "10: operator wasm has an import section"
fi
python3 - "$ROOT/apps/operator-sequence/operator.json" <<'PY' || fail "10: operator manifest is wrong"
import json, sys
m = json.load(open(sys.argv[1], encoding="utf-8"))
assert m["id"] == "std.sequence", m
assert m["version"] == "1.0.0", m
assert m["abi"] == 3, m
assert m["category"] == "stateful", m
assert m["status"] == "stable", m
assert m["emits"] == "on-match", m
assert m["deterministic"] is True, m
assert m["state"] == {"keyed": True, "encodingVersion": 3, "ttl": True}, m
assert m["package"] == "apps/operator-sequence", m
assert m["artifact"] == "operator-sequence.wasm", m
assert "sequence" in m["summary"].lower(), m["summary"]
PY
pass "10. identical output and keyed state across fresh data dirs and default-vs-1-record host batch sizes; no imports; v1+v3+watermark exports; manifest is std.sequence 1.0.0 abi 3 stateful stable on-match"

# ---------------------------------------------------------------------------
# 11. accepted maximum limits: 8 predicates / 8 captures, 16 steps
# ---------------------------------------------------------------------------
write_spec "$WORK/spec-limit1.json" "p177-limit1" "$WORK/data-limit1.jsonl" \
  "p177-limit1-state" "p177-limit1-out" "$WORK/cfg-limit1.json"
"$EXE" pipeline run --data-dir "$WORK/d-limit1" --spec "$WORK/spec-limit1.json" \
  > "$WORK/out-limit1.txt" 2> "$WORK/err-limit1.txt" ||
  { tail -8 "$WORK/err-limit1.txt" >&2; fail "11: 8-predicate/8-capture config failed"; }
python3 - "$WORK/out-limit1.txt" <<'PY' || fail "11: 8-capture output is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
fields = rows[0]["steps"][0]["fields"]
assert fields == {"f%d" % i: i for i in range(8)}, fields
PY

write_spec "$WORK/spec-limit2.json" "p177-limit2" "$WORK/data-limit2.jsonl" \
  "p177-limit2-state" "p177-limit2-out" "$WORK/cfg-limit2.json"
"$EXE" pipeline run --data-dir "$WORK/d-limit2" --spec "$WORK/spec-limit2.json" \
  > "$WORK/out-limit2.txt" 2> "$WORK/err-limit2.txt" ||
  { tail -8 "$WORK/err-limit2.txt" >&2; fail "11: 16-step config failed"; }
read_topic "p177-limit2-state" "$WORK/d-limit2" "$WORK/state-limit2.tsv" || fail "11: could not read 16-step state"
python3 - "$WORK/out-limit2.txt" "$WORK/state-limit2.tsv" <<'PY' || fail "11: 16-step match/state is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
r = rows[0]
assert r["seq"] == 1 and r["first_ts"] == 0 and r["last_ts"] == 15, r
assert len(r["steps"]) == 16, r
assert [s["fields"]["v"] for s in r["steps"]] == list(range(16)), r
latest = {}
for line in open(sys.argv[2], encoding="utf-8"):
    if line.strip():
        p = line.rstrip("\n").split("\t")
        latest[p[2].rsplit("/", 1)[-1]] = json.loads(p[3])
st = latest["t1"]
assert st["seq"] == 1 and len(st["attempts"]) == 15, (st["seq"], len(st["attempts"]))
PY
pass "11. maximum 8 predicates/8 captures in one step and a 16-step pattern are accepted; the 16-tick stream yields one 16-step match and leaves 15 partial attempts"

echo "E2E-P177-SEQUENCE: $PASS passed"
