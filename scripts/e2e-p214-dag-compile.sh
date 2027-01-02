#!/bin/bash
# E2E-P214-DAG-COMPILE: B1 — the static DAG IR and compiler. Runtime,
# merge and plan/apply exposure live in p215/p216/p217; this gate pins the
# compiler itself and the structural refusals a graph must still pass.
#
#   1. core/pipeline's graph compiler tests pass on native and wasm-gc
#      (legacy sugar, graph golden, invalid graphs, merge schema,
#      reachability/cycle limits, host expression hook).
#   2. the host mbel front end validates edge conditions (apps/moonflux
#      graph test), so a structurally valid graph with bad mbel expression
#      is still refused.
#   3. B4 exposure: `pipeline plan` accepts a valid `spec.graph` and
#      declares the graph contract, still refuses a cyclic graph by path,
#      and the legacy linear plan keeps its exact old semantics.
#   4. p172 still refuses nodes/edges/branches and the other contract
#      fields.
#
# This gate does not claim DAG runtime support; B2/B4 own that.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p214.XXXXXX)"
PASS=0

fail() { echo "E2E-P214-DAG-COMPILE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P214-DAG-COMPILE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

# ---- 1. pure compiler tests on two backends -------------------------------
moon test --target native core/pipeline > "$WORK/b1-native.log" 2>&1 ||
  { cat "$WORK/b1-native.log" >&2; fail "1: core/pipeline native tests failed"; }
grep -q 'failed: 0' "$WORK/b1-native.log" ||
  { cat "$WORK/b1-native.log" >&2; fail "1: core/pipeline native tests reported failures"; }
moon test --target wasm-gc core/pipeline > "$WORK/b1-wasm.log" 2>&1 ||
  { cat "$WORK/b1-wasm.log" >&2; fail "1: core/pipeline wasm-gc tests failed"; }
grep -q 'failed: 0' "$WORK/b1-wasm.log" ||
  { cat "$WORK/b1-wasm.log" >&2; fail "1: core/pipeline wasm-gc tests reported failures"; }
pass "1: graph IR/compiler tests pass on native and wasm-gc"

# ---- 2. host mbel validation of edge conditions ---------------------------
moon test --target native apps/moonflux > "$WORK/b1-host.log" 2>&1 ||
  { cat "$WORK/b1-host.log" >&2; fail "2: apps/moonflux tests failed"; }
grep -q 'failed: 0' "$WORK/b1-host.log" ||
  { cat "$WORK/b1-host.log" >&2; fail "2: apps/moonflux tests reported failures"; }
pass "2: host mbel front end validates graph edge conditions"

# ---- 3. B4 exposes plan; an invalid graph is still refused by path --------
cat > "$WORK/graph.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b1"},"spec":{"source":{"type":"file","path":"in.jsonl"},"topic":{"name":"events"},"graph":{"nodes":[{"id":"pass","kind":"transform","transform":{"type":"mbel-record","filter":"payload.v > 0"}},{"id":"out","kind":"sink","sink":{"type":"stdout"}}],"edges":[{"from":"$source","to":"pass","when":"payload.v > 0"},{"from":"pass","to":"out"}]}}}
JSON
"$EXE" pipeline plan --file "$WORK/graph.json" --data-dir "$WORK/data" \
  > "$WORK/graph-plan.out" 2>&1 ||
  { cat "$WORK/graph-plan.out" >&2; fail "3: pipeline plan refused a valid spec.graph after B4"; }
grep -qF 'topology=general-dag' "$WORK/graph-plan.out" &&
  grep -qF 'general_dag=supported' "$WORK/graph-plan.out" &&
  grep -qF 'graph: routing=first-match; nodes=3; edges=2' "$WORK/graph-plan.out" ||
  { cat "$WORK/graph-plan.out" >&2; fail "3: graph plan declaration is missing"; }

# A structurally invalid graph is still refused by path, not run.
cat > "$WORK/cycle.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b1-cycle"},"spec":{"source":{"type":"file","path":"in.jsonl"},"topic":{"name":"events"},"graph":{"nodes":[{"id":"a","kind":"transform","transform":{"type":"mbel-record","filter":"true"}},{"id":"b","kind":"transform","transform":{"type":"mbel-record","filter":"true"}},{"id":"out","kind":"sink","sink":{"type":"stdout"}}],"edges":[{"from":"$source","to":"a"},{"from":"a","to":"b"},{"from":"b","to":"a"},{"from":"b","to":"out"}]}}}
JSON
if "$EXE" pipeline plan --file "$WORK/cycle.json" --data-dir "$WORK/data" \
    > "$WORK/cycle-plan.out" 2>&1; then
  cat "$WORK/cycle-plan.out" >&2
  fail "3: pipeline plan accepted a cyclic graph"
fi
grep -qF '$.spec.graph.edges: [bad-value] graph contains a directed cycle' "$WORK/cycle-plan.out" ||
  { cat "$WORK/cycle-plan.out" >&2; fail "3: cycle refusal did not name the graph edges path"; }

cat > "$WORK/legacy.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b1"},"spec":{"source":{"type":"file","path":"in.jsonl"},"topic":{"name":"events"},"sink":{"type":"stdout"}}}
JSON
"$EXE" pipeline plan --file "$WORK/legacy.json" --data-dir "$WORK/data" \
  > "$WORK/legacy-plan.out" 2>&1 ||
  { cat "$WORK/legacy-plan.out" >&2; fail "3: legacy pipeline plan failed"; }
grep -qF 'general_dag=unsupported' "$WORK/legacy-plan.out" &&
  grep -qF 'topology=linear-chain-with-fanout' "$WORK/legacy-plan.out" ||
  { cat "$WORK/legacy-plan.out" >&2; fail "3: legacy semantics changed during B1"; }
pass "3: plan accepts a valid graph, refuses a cycle by path; legacy plan semantics unchanged"

# ---- 4. the existing contract gate still holds -----------------------------
MOONFLUX_EXE="$EXE" "$ROOT/scripts/e2e-p172-architecture-semantics.sh" \
  > "$WORK/p172.log" 2>&1 ||
  { cat "$WORK/p172.log" >&2; fail "4: p172 architecture contract failed"; }
pass "4: p172 still refuses nodes/edges/branches and unsupported EOS/DAG fields"

echo "E2E-P214-DAG-COMPILE: $PASS/4 passed"
