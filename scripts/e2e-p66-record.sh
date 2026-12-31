#!/bin/bash
# E2E-P66-RECORD: the mbel-record transform (M1) — filter/project/unnest/key
# over decoded JSON records, expressions still evaluated by mbel.
#
# Covered:
#   1. filter + project: non-matching records are dropped; projected values
#      keep JSON types; a missing field becomes JSON null
#   2. key rewrite: emitted record keys are the key expression's strings
#   3. unnest: one input record expands to one output per array element,
#      project sees `item`, key is evaluated per output row; an empty array
#      emits no row
#   4. function set: a record expression resolves the set's user function
#   5. standard dialect: filter/project/key use let bindings, array and
#      string slices, and top-level if-expressions at runtime
#   6. rejections: an empty node and `item` without unnest fail at publish;
#      a non-boolean filter fails at run time with the reason and no output
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p66.XXXXXX)"
PASS=0

fail() { echo "E2E-P66-RECORD FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P66-RECORD PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/in.jsonl" <<'EOF'
{"status":"paid","id":"o1","amount":42,"ts":"2024-01-02","items":[{"sku":"A","qty":1},{"sku":"B","qty":2}]}
{"status":"void","id":"o2","amount":5,"ts":"2024-01-02","items":[{"sku":"C","qty":1}]}
{"status":"paid","id":"o3","amount":7,"ts":"2024-01-03","items":[]}
EOF

# write_spec <out> <name> <transform json> <sink json> [input-file]
write_spec() {
  local out="$1" name="$2" transform="$3" sink="$4"
  local input="${5:-$WORK/in.jsonl}"
  python3 - "$out" "$name" "$transform" "$sink" "$input" <<'PY'
import json, sys
out, name, transform, sink, input_path = sys.argv[1:]
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": {"type": "file", "path": input_path},
        "topic": {"name": name + "-events"},
        "transforms": [json.loads(transform)],
        "sink": json.loads(sink),
    },
}
with open(out, "w", encoding="utf-8") as f:
    json.dump(spec, f, indent=2)
PY
}

# ---- 1. filter + project ----
T1='{"type":"mbel-record","filter":"payload.status == \"paid\"","project":{"id":"payload.id","amount":"payload.amount","day":"string(day(date(payload.ts)))","missing":"payload.nope"}}'
write_spec "$WORK/flat.json" "p66-flat" "$T1" '{"type":"stdout"}'
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/flat.json" > "$WORK/flat.out" 2> "$WORK/flat.err" ||
  { tail -5 "$WORK/flat.err" >&2; fail "1: flat pipeline failed"; }
python3 - "$WORK/flat.out" <<'PY' || fail "1: filter/project results are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
want = [
    {"id": "o1", "amount": 42, "day": "2", "missing": None},
    {"id": "o3", "amount": 7, "day": "3", "missing": None},
]
assert rows == want, f"got {rows!r}, want {want!r}"
PY
pass "1. filter dropped the void record; project preserved JSON types and emitted null for a missing field"

# ---- 2. key rewrite (topic sink + consume shows the keys) ----
T2='{"type":"mbel-record","filter":"payload.status == \"paid\"","project":{"id":"payload.id"},"key":"payload.id + \":key\""}'
write_spec "$WORK/key.json" "p66-key" "$T2" '{"type":"topic","name":"p66-key-out"}'
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/key.json" > "$WORK/key.run" 2> "$WORK/key.err" ||
  { tail -5 "$WORK/key.err" >&2; fail "2: key pipeline failed"; }
"$EXE" consume --data-dir "$WORK/d2" --topic p66-key-out --from 0 > "$WORK/key.out" 2> "$WORK/key.consume.err" ||
  { tail -5 "$WORK/key.consume.err" >&2; fail "2: consume failed"; }
python3 - "$WORK/key.out" <<'PY' || fail "2: rewritten keys are wrong"
import sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
keys = [r[2] for r in rows]
vals = [r[3] for r in rows]
assert keys == ["o1:key", "o3:key"], f"keys {keys!r}"
assert vals == ['{"id":"o1"}', '{"id":"o3"}'], f"values {vals!r}"
PY
pass "2. key expression rewrote record keys to o1:key and o3:key"

# ---- 3. unnest: one record -> many, project sees item, key per row ----
T3='{"type":"mbel-record","filter":"payload.status == \"paid\"","unnest":"payload.items","project":{"order":"payload.id","sku":"item.sku","qty":"item.qty"},"key":"payload.id + \":\" + item.sku"}'
write_spec "$WORK/unnest.json" "p66-unnest" "$T3" '{"type":"topic","name":"p66-unnest-out"}'
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/unnest.json" > "$WORK/unnest.run" 2> "$WORK/unnest.err" ||
  { tail -5 "$WORK/unnest.err" >&2; fail "3: unnest pipeline failed"; }
"$EXE" consume --data-dir "$WORK/d3" --topic p66-unnest-out --from 0 > "$WORK/unnest.out" 2> "$WORK/unnest.consume.err" ||
  { tail -5 "$WORK/unnest.consume.err" >&2; fail "3: consume failed"; }
python3 - "$WORK/unnest.out" <<'PY' || fail "3: unnest results are wrong"
import json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
keys = [r[2] for r in rows]
vals = [json.loads(r[3]) for r in rows]
assert keys == ["o1:A", "o1:B"], f"keys {keys!r}"
assert vals == [
    {"order": "o1", "sku": "A", "qty": 1},
    {"order": "o1", "sku": "B", "qty": 2},
], f"values {vals!r}"
PY
pass "3. unnest expanded o1 into sku A/B rows with per-item keys; o3's empty items emitted no row"

# ---- 4. function set resolves in a record expression ----
cat > "$WORK/fns.json" <<'EOF'
{
  "name": "textkit",
  "version": 1,
  "functions": [
    {"name": "shout", "params": ["x"], "body": "upper(x) + \"!\"", "description": "uppercase and exclaim"}
  ]
}
EOF
"$EXE" function-set create --file "$WORK/fns.json" --data-dir "$WORK/d4" > "$WORK/fns.create" 2>&1 ||
  { cat "$WORK/fns.create" >&2; fail "4: function-set create failed"; }
T4='{"type":"mbel-record","filter":"payload.status == \"paid\"","project":{"label":"shout(payload.id)"},"functions":"textkit"}'
write_spec "$WORK/fn.json" "p66-fn" "$T4" '{"type":"stdout"}'
"$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/fn.json" > "$WORK/fn.out" 2> "$WORK/fn.err" ||
  { tail -5 "$WORK/fn.err" >&2; fail "4: function-set pipeline failed"; }
python3 - "$WORK/fn.out" <<'PY' || fail "4: function-set projection is wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == [{"label": "O1!"}, {"label": "O3!"}], rows
PY
pass "4. record expression resolved the textkit set's shout() and projected its output"

# ---- 5. standard-dialect record expressions ----
cat > "$WORK/std.jsonl" <<'EOF'
{"status":"paid","id":"o1","price":5,"arr":[10,20,30,40],"name":"héllo"}
{"status":"paid","id":"o3","price":7,"arr":[5,6,7,8],"name":"wörld"}
EOF
T5='{"type":"mbel-record","filter":"let p = payload.price; p > 0","project":{"doubled":"let x = payload.price; x * 2","arr":"payload.arr[1:3]","name":"payload.name[0:2]","pos":"if payload.price > 0 { \"yes\" } else { \"no\" }"},"key":"let k = payload.id; k + \":std\""}'
write_spec "$WORK/std.json" "p66-std" "$T5" '{"type":"topic","name":"p66-std-out"}' "$WORK/std.jsonl"
"$EXE" pipeline run --data-dir "$WORK/d5std" --spec "$WORK/std.json" > "$WORK/std.run" 2> "$WORK/std.err" ||
  { tail -5 "$WORK/std.err" >&2; fail "5: standard-dialect pipeline failed (the classic runtime still rejects let/slices)"; }
"$EXE" consume --data-dir "$WORK/d5std" --topic p66-std-out --from 0 > "$WORK/std.out" 2> "$WORK/std.consume.err" ||
  { tail -5 "$WORK/std.consume.err" >&2; fail "5: consume failed"; }
python3 - "$WORK/std.out" <<'PY' || fail "5: standard-dialect results are wrong"
import json, sys
rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
keys = [r[2] for r in rows]
vals = [json.loads(r[3]) for r in rows]
assert keys == ["o1:std", "o3:std"], f"keys {keys!r}"
assert vals == [
    {"doubled": 10, "arr": [20, 30], "name": "hé", "pos": "yes"},
    {"doubled": 14, "arr": [6, 7], "name": "wö", "pos": "yes"},
], vals
PY
pass "5. standard let bindings, array/string slices and top-level if-expressions ran in filter, project and key"

# ---- 6. publish-time and run-time rejections ----
T5='{"type":"mbel-record"}'
write_spec "$WORK/empty.json" "p66-empty" "$T5" '{"type":"stdout"}'
if "$EXE" pipeline run --data-dir "$WORK/d6" --spec "$WORK/empty.json" > "$WORK/empty.out" 2> "$WORK/empty.err"; then
  fail "6: empty mbel-record accepted"
fi
grep -q "at least one of filter, project, unnest or key" "$WORK/empty.err" ||
  { tail -5 "$WORK/empty.err" >&2; fail "6: empty-node refusal lacks its reason"; }

T6='{"type":"mbel-record","project":{"sku":"item.sku"}}'
write_spec "$WORK/no-unnest.json" "p66-no-unnest" "$T6" '{"type":"stdout"}'
if "$EXE" pipeline run --data-dir "$WORK/d6" --spec "$WORK/no-unnest.json" > "$WORK/no-unnest.out" 2> "$WORK/no-unnest.err"; then
  fail "6: item without unnest was accepted"
fi
grep -q "item is only available when unnest" "$WORK/no-unnest.err" ||
  { tail -5 "$WORK/no-unnest.err" >&2; fail "6: item-without-unnest refusal lacks its reason"; }

T7='{"type":"mbel-record","filter":"payload.amount"}'
write_spec "$WORK/nonbool.json" "p66-nonbool" "$T7" '{"type":"stdout"}'
if "$EXE" pipeline run --data-dir "$WORK/d6" --spec "$WORK/nonbool.json" > "$WORK/nonbool.out" 2> "$WORK/nonbool.err"; then
  fail "6: non-boolean filter was accepted"
fi
grep -q "filter must evaluate to a boolean" "$WORK/nonbool.err" ||
  { tail -5 "$WORK/nonbool.err" >&2; fail "6: non-boolean refusal lacks its reason"; }
[ ! -s "$WORK/nonbool.out" ] || fail "6: failing record batch still emitted output"
pass "6. empty node and item-without-unnest fail at publish; non-boolean filter fails at run time with no output"

echo "E2E-P66-RECORD: $PASS passed"
