#!/bin/bash
# E2E-P65-MBEL-BUILTINS: moonflux on mbel 0.6.0 — the eKuiper-compatible pure
# builtins are reachable through ordinary expr transform nodes, and the
# publish-time static check no longer rejects calendar expressions whose
# field values are dates rather than field names.
#
# Covered:
#   1. string/hash/math builtins over JSON record fields (md5, substring,
#      regexp_replace, 2-arg round) — original types preserved by fromPairs
#   2. datetime builtins over a JSON date field (date/format_time/day/
#      day_of_week): the field-name probe shape cannot parse "ts" as a date;
#      the date-shaped probe publishes it, and runtime reads the real time
#   3. array/cast/null builtins (sequence, array_cardinality,
#      array_intersect, cast, isnull, coalesce)
#   4. JSON builtins (json_path_query) over a JSON literal
#   5. an unknown function is still rejected at publish time
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/cli/cli.exe}"
WORK="$(mktemp -d /tmp/moonflux-p65.XXXXXX)"
PASS=0

fail() { echo "E2E-P65-MBEL-BUILTINS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P65-MBEL-BUILTINS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/in.jsonl" <<'EOF'
{"name":"Alice","ts":"2024-01-02"}
{"name":"Bob","ts":"2024-02-29"}
EOF

# write_spec <out> <name> <expr>
write_spec() {
  local out="$1" name="$2" expr="$3"
  python3 - "$out" "$name" "$expr" "$WORK" <<'PY'
import json, sys
out, name, expr, work = sys.argv[1:]
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": {"type": "file", "path": work + "/in.jsonl"},
        "topic": {"name": name + "-events"},
        "transforms": [{"type": "expr", "expr": expr}],
        "sink": {"type": "stdout"},
    },
}
with open(out, "w", encoding="utf-8") as f:
    json.dump(spec, f, indent=2)
PY
}

# ---- 1. string/hash/math builtins over JSON fields ----
EXPR1='toJSON(fromPairs([["md5", md5(get(fromJSON(value), "name"))], ["sub", substring(get(fromJSON(value), "name"), 1, 3)], ["re", regexp_replace(get(fromJSON(value), "name"), "[aeiou]", "*")], ["round", round(3.14159, 2)]]))'
write_spec "$WORK/strings.json" "p65-strings" "$EXPR1"
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/strings.json" > "$WORK/strings.out" 2> "$WORK/strings.err" ||
  { tail -5 "$WORK/strings.err" >&2; fail "1: strings pipeline failed"; }
python3 - "$WORK/strings.out" <<'PY' || fail "1: string/hash/math results are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
want = [
    {"md5": "64489c85dc2fe0787b85cd87214b3810", "sub": "li", "re": "Al*c*", "round": 3.14},
    {"md5": "2fc1c0beb992cd7096975cfebf9d5c3b", "sub": "ob", "re": "B*b", "round": 3.14},
]
assert rows == want, f"got {rows!r}, want {want!r}"
PY
pass "1. md5/substring/regexp_replace/2-arg round run over JSON fields and keep JSON types"

# ---- 2. datetime builtins over a JSON date field (date-shaped probe) ----
EXPR2='format_time(date(get(fromJSON(value), "ts")), "yyyy-MM-dd") + ":" + string(day(date(get(fromJSON(value), "ts")))) + ":" + string(day_of_week(date(get(fromJSON(value), "ts"))))'
write_spec "$WORK/dates.json" "p65-dates" "$EXPR2"
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/dates.json" > "$WORK/dates.out" 2> "$WORK/dates.err" ||
  { tail -5 "$WORK/dates.err" >&2; fail "2: datetime pipeline failed (date-shaped probe?)"; }
python3 - "$WORK/dates.out" <<'PY' || fail "2: datetime results are wrong"
import sys
rows = [l.strip() for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
want = ["2024-01-02:2:2", "2024-02-29:29:4"]
assert rows == want, f"got {rows!r}, want {want!r}"
PY
pass "2. date/format_time/day/day_of_week publish over a JSON date field and read the real runtime value"

# ---- 3. array/cast/null builtins ----
EXPR3='toJSON(fromPairs([["card", array_cardinality(sequence(1, 5))], ["inter", array_intersect([1,2,3], [2,3,4])], ["cast", cast(1.9, "bigint")], ["null", isnull(nil)], ["coal", coalesce(nil, "x")]]))'
write_spec "$WORK/arrays.json" "p65-arrays" "$EXPR3"
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/arrays.json" > "$WORK/arrays.out" 2> "$WORK/arrays.err" ||
  { tail -5 "$WORK/arrays.err" >&2; fail "3: array/cast pipeline failed"; }
python3 - "$WORK/arrays.out" <<'PY' || fail "3: array/cast/null results are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
want = {"card": 5, "inter": [2, 3], "cast": 1, "null": True, "coal": "x"}
assert rows == [want, want], f"got {rows!r}, want {[want, want]!r}"
PY
pass "3. sequence/array_cardinality/array_intersect/cast/isnull/coalesce behave as declared"

# ---- 4. JSON builtins (JSONPath) ----
EXPR4='toJSON(json_path_query("{\"a\":{\"b\":[1,2]}}", "$.a.b[*]"))'
write_spec "$WORK/jsonpath.json" "p65-jsonpath" "$EXPR4"
"$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/jsonpath.json" > "$WORK/jsonpath.out" 2> "$WORK/jsonpath.err" ||
  { tail -5 "$WORK/jsonpath.err" >&2; fail "4: jsonpath pipeline failed"; }
python3 - "$WORK/jsonpath.out" <<'PY' || fail "4: JSONPath result is wrong"
import sys
rows = [l.strip() for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert rows == ["[1,2]", "[1,2]"], rows
PY
pass "4. json_path_query returns the matching JSON values"

# ---- 5. unknown functions still fail the publish-time check ----
write_spec "$WORK/bad.json" "p65-bad" 'nosuchfn(value)'
if "$EXE" pipeline run --data-dir "$WORK/d5" --spec "$WORK/bad.json" > "$WORK/bad.out" 2> "$WORK/bad.err"; then
  fail "5: unknown function was accepted"
fi
grep -q "nosuchfn\|unknown" "$WORK/bad.err" ||
  { tail -5 "$WORK/bad.err" >&2; fail "5: unknown function refusal is not named"; }
[ ! -s "$WORK/bad.out" ] || fail "5: rejected expression still produced records"
pass "5. unknown function rejected at publish time with no output"

echo "E2E-P65-MBEL-BUILTINS: $PASS passed"
