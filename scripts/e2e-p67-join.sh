#!/bin/bash
# E2E-P67-JOIN: M2 windowed two-input join (spec.sources + join transform).
#
# Covered:
#   1. inner join on a key expression over event-time windows (ts fields)
#   2. full join: matched pair plus unmatched left/right rows with explicit nulls
#   3. cross join inside the window: every pair within |dt| <= window_ms
#   4. an undeclared right source is rejected at publish time; a group extra
#      source without a control plane is rejected at run time by name
#      (topic extras are covered by e2e-p71; group extras by e2e-p83)
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p67.XXXXXX)"
PASS=0

fail() { echo "E2E-P67-JOIN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P67-JOIN PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/left.jsonl" <<'EOF'
{"id":"a","ts":1000,"v":"L1"}
{"id":"b","ts":2000,"v":"L2"}
{"id":"a","ts":3000,"v":"L3"}
EOF
cat > "$WORK/right.jsonl" <<'EOF'
{"id":"a","ts":1500,"r":"R1"}
{"id":"c","ts":2500,"r":"R2"}
EOF

# write_spec <out> <name> <how> <on or empty> <right source json>
write_spec() {
  local out="$1" name="$2" how="$3" on="$4" right_src="$5"
  python3 - "$out" "$name" "$how" "$on" "$right_src" "$WORK" <<'PY'
import json, sys
out, name, how, on, right_src, work = sys.argv[1:]
join = {
    "type": "join",
    "right": "rights",
    "how": how,
    "window_ms": 1000,
    "left_time_field": "ts",
    "right_time_field": "ts",
    "time_format": "epoch_ms",
}
if on:
    join["on"] = on
project = {
    "type": "mbel-record",
    "project": {
        "l": "payload.left.id",
        "r": "payload.right.id",
        "lt": "payload.left.ts",
        "rt": "payload.right.ts",
    },
}
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": {"type": "file", "path": work + "/left.jsonl"},
        "sources": {"rights": json.loads(right_src)},
        "topic": {"name": name + "-events"},
        "state": {"topic": name + "-state"},
        "transforms": [join, project],
        "sink": {"type": "stdout"},
    },
}
with open(out, "w", encoding="utf-8") as f:
    json.dump(spec, f, indent=2)
PY
}

FILE_SRC='{"type":"file","path":"'"$WORK"'/right.jsonl"}'

# ---- 1. inner join ----
write_spec "$WORK/inner.json" "p67-inner" "inner" "left.payload.id == right.payload.id" "$FILE_SRC"
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/inner.json" > "$WORK/inner.out" 2> "$WORK/inner.err" ||
  { tail -5 "$WORK/inner.err" >&2; fail "1: inner join pipeline failed"; }
python3 - "$WORK/inner.out" <<'PY' || fail "1: inner join result is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
want = [{"l": "a", "r": "a", "lt": 1000, "rt": 1500}]
assert rows == want, f"got {rows!r}, want {want!r}"
PY
pass "1. inner join matched a@1000 with a@1500 inside the 1000ms window and nothing else"

# ---- 2. full join: unmatched rows carry explicit nulls ----
write_spec "$WORK/full.json" "p67-full" "full" "left.payload.id == right.payload.id" "$FILE_SRC"
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/full.json" > "$WORK/full.out" 2> "$WORK/full.err" ||
  { tail -5 "$WORK/full.err" >&2; fail "2: full join pipeline failed"; }
python3 - "$WORK/full.out" <<'PY' || fail "2: full join results are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
want = [
    {"l": "a", "r": "a", "lt": 1000, "rt": 1500},
    {"l": "b", "r": None, "lt": 2000, "rt": None},
    {"l": "a", "r": None, "lt": 3000, "rt": None},
    {"l": None, "r": "c", "lt": None, "rt": 2500},
]
assert rows == want, f"got {rows!r}, want {want!r}"
PY
pass "2. full join emitted the matched pair, unmatched left rows and unmatched right row with nulls"

# ---- 3. cross join: all pairs within the window ----
write_spec "$WORK/cross.json" "p67-cross" "cross" "" "$FILE_SRC"
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/cross.json" > "$WORK/cross.out" 2> "$WORK/cross.err" ||
  { tail -5 "$WORK/cross.err" >&2; fail "3: cross join pipeline failed"; }
python3 - "$WORK/cross.out" <<'PY' || fail "3: cross join results are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
want = [
    {"l": "a", "r": "a", "lt": 1000, "rt": 1500},
    {"l": "b", "r": "a", "lt": 2000, "rt": 1500},
    {"l": "b", "r": "c", "lt": 2000, "rt": 2500},
    {"l": "a", "r": "c", "lt": 3000, "rt": 2500},
]
assert rows == want, f"got {rows!r}, want {want!r}"
PY
pass "3. cross join paired every left/right row within 1000ms and skipped the 1500ms pairs"

# ---- 4. publish-time refusals ----
write_spec "$WORK/undeclared.json" "p67-undeclared" "inner" "true" "$FILE_SRC"
python3 - "$WORK/undeclared.json" <<'PY'
import json, sys
p = sys.argv[1]
d = json.load(open(p))
d["spec"]["transforms"][0]["right"] = "missing"
json.dump(d, open(p, "w"), indent=2)
PY
if "$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/undeclared.json" > "$WORK/undeclared.out" 2> "$WORK/undeclared.err"; then
  fail "4: undeclared right source was accepted"
fi
grep -q "not declared in spec.sources" "$WORK/undeclared.err" ||
  { tail -5 "$WORK/undeclared.err" >&2; fail "4: undeclared-source refusal lacks its reason"; }

write_spec "$WORK/group-right.json" "p67-group-right" "inner" "true" '{"type":"group","name":"other","group":"g"}'
if "$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/group-right.json" > "$WORK/group-right.out" 2> "$WORK/group-right.err"; then
  fail "4: group extra source without a control plane was accepted"
fi
grep -q "needs a coordinator" "$WORK/group-right.err" ||
  { tail -5 "$WORK/group-right.err" >&2; fail "4: group-extra-source refusal lacks its reason"; }
pass "4. an undeclared right source is refused at publish time; a group extra source without a coordinator is refused at run time"

echo "E2E-P67-JOIN: $PASS passed"
