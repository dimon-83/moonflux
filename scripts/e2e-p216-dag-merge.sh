#!/bin/bash
# E2E-P216-DAG-MERGE: B3 union merge.
#
#   1. two filtered branches converge on a union merge; the merged batch is
#      the union of incoming edges in edge-declaration order (hi records
#      first, then lo records).
#   2. edge_routing=all sends one record to both branches; the union merge
#      emits both copies (duplicates are explicit, not deduplicated).
#   3. a one-input union merge is accepted; an unknown merge mode is refused
#      by name. keyed/barrier modes are covered by e2e-p223.
#
# Outbox/retry and branch state isolation use the B2 delivery path (p215);
# union merge is not atomic across branches.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p216.XXXXXX)"
PASS=0

fail() { echo "E2E-P216-DAG-MERGE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P216-DAG-MERGE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

# ---- 1. union order follows incoming edge declaration order --------------
printf '{"score":90,"name":"a"}\n{"score":10,"name":"b"}\n{"score":85,"name":"c"}\n' > "$WORK/in1.jsonl"
cat > "$WORK/merge.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b3-merge"},"spec":{"source":{"type":"file","path":"$WORK/in1.jsonl"},"topic":{"name":"dag-b3-merge-in"},"graph":{"edge_routing":"first-match","nodes":[{"id":"fhi","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score >= 80","project":{"name":"payload.name"}}},{"id":"flo","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score < 80","project":{"name":"payload.name"}}},{"id":"m","kind":"merge","mode":"union"},{"id":"out","kind":"sink","sink":{"type":"file","path":"$WORK/merged.jsonl"}}],"edges":[{"from":"\$source","to":"fhi","when":"payload.score >= 80"},{"from":"\$source","to":"flo","when":"payload.score < 80"},{"from":"fhi","to":"m"},{"from":"flo","to":"m"},{"from":"m","to":"out"}]}}}
JSON
"$EXE" pipeline run --spec "$WORK/merge.json" --data-dir "$WORK/d-merge" \
  > "$WORK/merge.out" 2> "$WORK/merge.err" ||
  { tail -20 "$WORK/merge.err" >&2; fail "1: union merge run failed"; }
printf '{"name":"a"}\n{"name":"c"}\n{"name":"b"}\n' > "$WORK/want-merged.jsonl"
cmp "$WORK/merged.jsonl" "$WORK/want-merged.jsonl" ||
  { cat "$WORK/merged.jsonl" >&2; fail "1: union order is not hi-then-lo by edge declaration"; }
pass "1: union merge emits incoming branches in edge-declaration order"

# ---- 2. all-routing duplicates survive union merge ------------------------
printf '{"v":1}\n' > "$WORK/in2.jsonl"
cat > "$WORK/dup.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b3-dup"},"spec":{"source":{"type":"file","path":"$WORK/in2.jsonl"},"topic":{"name":"dag-b3-dup-in"},"graph":{"edge_routing":"all","nodes":[{"id":"a","kind":"transform","transform":{"type":"mbel-record","filter":"true"}},{"id":"b","kind":"transform","transform":{"type":"mbel-record","filter":"true"}},{"id":"m","kind":"merge","mode":"union"},{"id":"out","kind":"sink","sink":{"type":"file","path":"$WORK/dup.jsonl"}}],"edges":[{"from":"\$source","to":"a"},{"from":"\$source","to":"b"},{"from":"a","to":"m"},{"from":"b","to":"m"},{"from":"m","to":"out"}]}}}
JSON
"$EXE" pipeline run --spec "$WORK/dup.json" --data-dir "$WORK/d-dup" \
  > "$WORK/dup.out" 2> "$WORK/dup.err" ||
  { tail -20 "$WORK/dup.err" >&2; fail "2: duplicate union merge run failed"; }
[ "$(wc -l < "$WORK/dup.jsonl" | tr -d ' ')" = "2" ] ||
  { cat "$WORK/dup.jsonl" >&2; fail "2: union merge did not preserve both fanout copies"; }
pass "2: union merge preserves explicit duplicates from all-routing fanout"

# ---- 3. one-input merge accepted; unknown merge mode refused ----------------
cat > "$WORK/one.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b3-one"},"spec":{"source":{"type":"file","path":"$WORK/in2.jsonl"},"topic":{"name":"dag-b3-one-in"},"graph":{"nodes":[{"id":"t","kind":"transform","transform":{"type":"mbel-record","filter":"true"}},{"id":"m","kind":"merge","mode":"union"},{"id":"out","kind":"sink","sink":{"type":"file","path":"$WORK/one.jsonl"}}],"edges":[{"from":"\$source","to":"t"},{"from":"t","to":"m"},{"from":"m","to":"out"}]}}}
JSON
"$EXE" pipeline run --spec "$WORK/one.json" --data-dir "$WORK/d-one" \
  > "$WORK/one.out" 2> "$WORK/one.err" ||
  { tail -20 "$WORK/one.err" >&2; fail "3: one-input union merge failed"; }
grep -qF '{"v":1}' "$WORK/one.jsonl" || { cat "$WORK/one.jsonl" >&2; fail "3: one-input merge lost the record"; }
sed 's/"mode":"union"/"mode":"zip"/' "$WORK/one.json" > "$WORK/zip.json"
if "$EXE" pipeline run --spec "$WORK/zip.json" --data-dir "$WORK/d-zip" \
    > "$WORK/zip.out" 2> "$WORK/zip.err"; then
  fail "3: unknown merge mode was accepted"
fi
grep -qF "unsupported merge mode 'zip' (supported: union, keyed, barrier)" "$WORK/zip.err" ||
  { cat "$WORK/zip.err" >&2; fail "3: unknown merge refusal did not name the supported modes"; }
pass "3: one-input union merge works; an unknown merge mode is refused by name"

echo "E2E-P216-DAG-MERGE: $PASS/3 passed"
