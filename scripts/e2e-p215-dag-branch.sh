#!/bin/bash
# E2E-P215-DAG-BRANCH: B2 graph runtime.
#
#   1. first-match routing to two file sinks; a record matching no edge is
#      dropped and counted (stderr), with the expected per-sink records.
#   2. two stateful branches (counter) sharing the same key get isolated
#      state namespaces: hi = 1,2 and lo = 1, not a shared 1,2,3 sequence.
#   3. edge_routing=all fanout sends the same record to two sink nodes.
#   4. graph outbox: sink A succeeds, sink B fails; kill -9; restart with B
#      healthy flushes only B, A receives no duplicate, and each sink node
#      carries its own idempotency key.
#   5. an eligible graph runs through the columnar graph path (--engine
#      columnar) with the same sinks/drops as the row engine; a barrier merge
#      graph is refused by name; a legacy linear spec still runs through the
#      old runtime unchanged.
#
# B3 union merge and B4 plan/apply/view exposure have their own gates.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p215.XXXXXX)"
PASS=0
PIDS=""
RUN_PID=""
PID_A=""
PID_B=""

fail() { echo "E2E-P215-DAG-BRANCH FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P215-DAG-BRANCH PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$RUN_PID" ] && kill -9 "$RUN_PID" 2>/dev/null || true
  [ -n "$RUN_PID" ] && wait "$RUN_PID" 2>/dev/null || true
  [ -n "$PID_A" ] && kill -9 "$PID_A" 2>/dev/null || true
  [ -n "$PID_B" ] && kill -9 "$PID_B" 2>/dev/null || true
  [ -n "$PID_A" ] && wait "$PID_A" 2>/dev/null || true
  [ -n "$PID_B" ] && wait "$PID_B" 2>/dev/null || true
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

pick_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'; }
wait_server() { # port
  local i=0
  while [ "$i" -lt 80 ]; do
    lsof -i ":$1" -sTCP:LISTEN >/dev/null 2>&1 && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
start_server() { # port log postlog fail-first body
  python3 "$ROOT/scripts/http_fixture_server.py" --port "$1" --body "$5" \
    --log "$2" --post-log "$3" --fail-first "$4" > "$2.server" 2>&1 &
  echo $!
}

# ---- 1. first-match routing, no-hit drop count ----------------------------
printf '{"score":90,"name":"a"}\n{"score":10,"name":"b"}\n{"score":85,"name":"c"}\n{"score":50,"name":"d"}\n' > "$WORK/in1.jsonl"
cat > "$WORK/branch.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b2-branch"},"spec":{"source":{"type":"file","path":"$WORK/in1.jsonl"},"topic":{"name":"dag-b2-branch-in"},"graph":{"edge_routing":"first-match","nodes":[{"id":"fhi","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score >= 80","project":{"name":"payload.name","score":"payload.score"}}},{"id":"flo","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score < 20","project":{"name":"payload.name","score":"payload.score"}}},{"id":"oh","kind":"sink","sink":{"type":"file","path":"$WORK/hi.jsonl"}},{"id":"ol","kind":"sink","sink":{"type":"file","path":"$WORK/lo.jsonl"}}],"edges":[{"from":"\$source","to":"fhi","when":"payload.score >= 80"},{"from":"\$source","to":"flo","when":"payload.score < 20"},{"from":"fhi","to":"oh"},{"from":"flo","to":"ol"}]}}}
JSON
"$EXE" pipeline run --spec "$WORK/branch.json" --data-dir "$WORK/d-branch" \
  > "$WORK/branch.out" 2> "$WORK/branch.err" ||
  { tail -15 "$WORK/branch.err" >&2; fail "1: graph run failed"; }
[ "$(wc -l < "$WORK/hi.jsonl" | tr -d ' ')" = "2" ] ||
  { cat "$WORK/hi.jsonl" >&2; fail "1: hi sink did not receive 2 records"; }
[ "$(wc -l < "$WORK/lo.jsonl" | tr -d ' ')" = "1" ] ||
  { cat "$WORK/lo.jsonl" >&2; fail "1: lo sink did not receive 1 record"; }
grep -q '"name":"a"' "$WORK/hi.jsonl" && grep -q '"name":"c"' "$WORK/hi.jsonl" ||
  { cat "$WORK/hi.jsonl" >&2; fail "1: hi records are wrong"; }
grep -q '"name":"b"' "$WORK/lo.jsonl" || { cat "$WORK/lo.jsonl" >&2; fail "1: lo record is wrong"; }
grep -qF 'graph: dropped 1 record(s) with no matching edge' "$WORK/branch.err" ||
  { cat "$WORK/branch.err" >&2; fail "1: no-hit record was not counted"; }
pass "1: first-match routes to two sinks and counts one no-hit drop"

# ---- 2. state isolation between two branches ------------------------------
printf '{"score":90,"name":"a"}\n{"score":10,"name":"a"}\n{"score":85,"name":"a"}\n' > "$WORK/in2.jsonl"
cat > "$WORK/state.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b2-state"},"spec":{"source":{"type":"file","path":"$WORK/in2.jsonl"},"topic":{"name":"dag-b2-state-in"},"state":{"topic":"dag-b2-state-state"},"graph":{"edge_routing":"first-match","nodes":[{"id":"fhi","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score >= 80"}},{"id":"khi","kind":"transform","transform":{"type":"builtin","operator":"std.keyfield@1.0.0","config":{"field":"name"}}},{"id":"chi","kind":"transform","transform":{"type":"builtin","operator":"std.counter@1.0.0","config":{}}},{"id":"flo","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score < 80"}},{"id":"klo","kind":"transform","transform":{"type":"builtin","operator":"std.keyfield@1.0.0","config":{"field":"name"}}},{"id":"clo","kind":"transform","transform":{"type":"builtin","operator":"std.counter@1.0.0","config":{}}},{"id":"oh","kind":"sink","sink":{"type":"file","path":"$WORK/state-hi.jsonl"}},{"id":"ol","kind":"sink","sink":{"type":"file","path":"$WORK/state-lo.jsonl"}}],"edges":[{"from":"\$source","to":"fhi","when":"payload.score >= 80"},{"from":"\$source","to":"flo","when":"payload.score < 80"},{"from":"fhi","to":"khi"},{"from":"khi","to":"chi"},{"from":"chi","to":"oh"},{"from":"flo","to":"klo"},{"from":"klo","to":"clo"},{"from":"clo","to":"ol"}]}}}
JSON
"$EXE" pipeline run --spec "$WORK/state.json" --data-dir "$WORK/d-state" \
  > "$WORK/state.out" 2> "$WORK/state.err" ||
  { tail -20 "$WORK/state.err" >&2; fail "2: stateful graph run failed"; }
[ "$(tr '\n' ' ' < "$WORK/state-hi.jsonl")" = "1 2 " ] ||
  { cat "$WORK/state-hi.jsonl" >&2; fail "2: hi branch state is not 1,2"; }
[ "$(tr '\n' ' ' < "$WORK/state-lo.jsonl")" = "1 " ] ||
  { cat "$WORK/state-lo.jsonl" >&2; fail "2: lo branch state is not 1"; }
pass "2: two branches with the same key keep independent counter state"

# ---- 3. edge_routing=all fanout ------------------------------------------
printf '{"v":1}\n' > "$WORK/in3.jsonl"
cat > "$WORK/all.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b2-all"},"spec":{"source":{"type":"file","path":"$WORK/in3.jsonl"},"topic":{"name":"dag-b2-all-in"},"graph":{"edge_routing":"all","nodes":[{"id":"a","kind":"sink","sink":{"type":"file","path":"$WORK/all-a.jsonl"}},{"id":"b","kind":"sink","sink":{"type":"file","path":"$WORK/all-b.jsonl"}}],"edges":[{"from":"\$source","to":"a"},{"from":"\$source","to":"b"}]}}}
JSON
"$EXE" pipeline run --spec "$WORK/all.json" --data-dir "$WORK/d-all" \
  > "$WORK/all.out" 2> "$WORK/all.err" ||
  { tail -15 "$WORK/all.err" >&2; fail "3: all-routing run failed"; }
[ -s "$WORK/all-a.jsonl" ] && [ -s "$WORK/all-b.jsonl" ] ||
  { cat "$WORK/all-a.jsonl" "$WORK/all-b.jsonl" >&2; fail "3: fanout did not reach both sinks"; }
pass "3: edge_routing=all delivers a record to every matching sink node"

# ---- 4. graph outbox: per-sink progress across a kill ---------------------
PORT_A="$(pick_port)"
PORT_B="$(pick_port)"
: > "$WORK/a.http.log"; : > "$WORK/a.posts"
: > "$WORK/b.http.log"; : > "$WORK/b.posts"
: > "$WORK/b2.http.log"; : > "$WORK/b2.posts"
printf '{"ok":true}\n' > "$WORK/body.json"
PID_A="$(start_server "$PORT_A" "$WORK/a.http.log" "$WORK/a.posts" 0 "$WORK/body.json")"
PID_B="$(start_server "$PORT_B" "$WORK/b.http.log" "$WORK/b.posts" 1000 "$WORK/body.json")"
wait_server "$PORT_A" || { cat "$WORK/a.http.log.server" >&2; fail "4: A server did not start"; }
wait_server "$PORT_B" || { cat "$WORK/b.http.log.server" >&2; fail "4: B server did not start"; }
printf '{"score":90,"name":"hi"}\n{"score":10,"name":"lo"}\n' > "$WORK/in4.jsonl"
cat > "$WORK/outbox.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b2-outbox"},"spec":{"source":{"type":"file","path":"$WORK/in4.jsonl"},"topic":{"name":"dag-b2-outbox-in"},"state":{"topic":"dag-b2-outbox-state"},"graph":{"edge_routing":"first-match","nodes":[{"id":"fhi","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score >= 80"}},{"id":"flo","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score < 80"}},{"id":"sink-a","kind":"sink","sink":{"type":"http","url":"http://127.0.0.1:$PORT_A/hook"}},{"id":"sink-b","kind":"sink","sink":{"type":"http","url":"http://127.0.0.1:$PORT_B/hook"}}],"edges":[{"from":"\$source","to":"fhi","when":"payload.score >= 80"},{"from":"\$source","to":"flo","when":"payload.score < 80"},{"from":"fhi","to":"sink-a"},{"from":"flo","to":"sink-b"}]},"delivery":{"outbox":true}}}
JSON
"$EXE" pipeline run --spec "$WORK/outbox.json" --data-dir "$WORK/d-outbox" \
  > "$WORK/outbox1.out" 2> "$WORK/outbox1.err" &
RUN_PID=$!
ATTEMPTED=0
for _ in $(seq 1 200); do
  if grep -q '"method": "POST"' "$WORK/a.http.log" 2>/dev/null &&
    grep -q '"method": "POST"' "$WORK/b.http.log" 2>/dev/null; then
    ATTEMPTED=1; break
  fi
  sleep 0.1
done
[ "$ATTEMPTED" = "1" ] || { tail -20 "$WORK/outbox1.err" >&2; fail "4: A success/B attempt not observed"; }
sleep 0.2
kill -9 "$RUN_PID" 2>/dev/null || true
wait "$RUN_PID" 2>/dev/null || true
RUN_PID=""
A_BEFORE="$(grep -c 'POST' "$WORK/a.http.log" || true)"
[ "$A_BEFORE" = "1" ] || { cat "$WORK/a.http.log" >&2; fail "4: A received $A_BEFORE requests before crash, expected 1"; }
kill "$PID_B" 2>/dev/null || true
wait "$PID_B" 2>/dev/null || true
PID_B=""
PID_B="$(start_server "$PORT_B" "$WORK/b2.http.log" "$WORK/b2.posts" 0 "$WORK/body.json")"
wait_server "$PORT_B" || { cat "$WORK/b2.http.log.server" >&2; fail "4: healthy B did not start"; }
"$EXE" pipeline run --spec "$WORK/outbox.json" --data-dir "$WORK/d-outbox" \
  > "$WORK/outbox2.out" 2> "$WORK/outbox2.err" ||
  { tail -20 "$WORK/outbox2.err" >&2; fail "4: recovery run failed"; }
A_AFTER="$(grep -c 'POST' "$WORK/a.http.log" || true)"
[ "$A_AFTER" = "1" ] || { cat "$WORK/a.http.log" >&2; fail "4: A got $A_AFTER requests after restart (duplicate)"; }
B_POSTS="$(grep -c . "$WORK/b2.posts" || true)"
[ "$B_POSTS" = "1" ] || { cat "$WORK/b2.posts" >&2; fail "4: B accepted $B_POSTS bodies after restart, expected 1"; }
python3 - "$WORK/a.http.log" "$WORK/b2.http.log" "$WORK/a.posts" "$WORK/b2.posts" <<'PY' || fail "4: outbox idempotency keys or branch bodies are wrong"
import json, sys
a_log, b_log, a_posts, b_posts = sys.argv[1:]
def posts(path):
    return [json.loads(l) for l in open(path, encoding="utf-8") if l.strip()]
a, b = posts(a_log), posts(b_log)
assert len(a) == 1 and len(b) == 1, (a, b)
key = "X-Moonflux-Idempotency-Key"
assert a[0]["headers"].get(key) == "dag-b2-outbox:0:sink-0", a[0]
assert b[0]["headers"].get(key) == "dag-b2-outbox:0:sink-1", b[0]
assert open(a_posts, "rb").read() == b'{"score":90,"name":"hi"}\n'
assert open(b_posts, "rb").read() == b'{"score":10,"name":"lo"}\n'
PY
pass "4: graph outbox records per-sink progress and skips the successful branch on restart"

# ---- 5. columnar graph fast path and legacy linear regression -------------
python3 - "$WORK/branch.json" "$WORK/branch-col.json" "$WORK/hi-col.jsonl" "$WORK/lo-col.jsonl" <<'PY'
import json, sys
doc = json.load(open(sys.argv[1]))
doc["metadata"]["name"] = "dag-b2-col"
doc["spec"]["graph"]["nodes"][2]["sink"]["path"] = sys.argv[3]
doc["spec"]["graph"]["nodes"][3]["sink"]["path"] = sys.argv[4]
json.dump(doc, open(sys.argv[2], "w"))
PY
"$EXE" pipeline run --spec "$WORK/branch-col.json" --data-dir "$WORK/d-columnar" \
  --engine columnar > "$WORK/col.out" 2> "$WORK/col.err" ||
  { tail -15 "$WORK/col.err" >&2; fail "5: eligible graph refused --engine columnar"; }
cmp "$WORK/hi-col.jsonl" "$WORK/hi.jsonl" ||
  { cat "$WORK/hi-col.jsonl" >&2; fail "5: columnar graph hi sink differs from row"; }
cmp "$WORK/lo-col.jsonl" "$WORK/lo.jsonl" ||
  { cat "$WORK/lo-col.jsonl" >&2; fail "5: columnar graph lo sink differs from row"; }
grep -qF 'graph: dropped 1 record(s) with no matching edge' "$WORK/col.err" ||
  { cat "$WORK/col.err" >&2; fail "5: columnar graph drop report differs from row"; }
printf '{"k":"a","side":"a"}\n' > "$WORK/barrier-col-in.jsonl"
cat > "$WORK/barrier-col.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b2-col-barrier"},"spec":{"source":{"type":"file","path":"$WORK/barrier-col-in.jsonl"},"state":{"topic":"dag-b2-col-barrier-state"},"topic":{"name":"dag-b2-col-barrier-in"},"graph":{"nodes":[{"id":"a","kind":"transform","transform":{"type":"mbel-record","filter":"true","key":"payload.k"}},{"id":"b","kind":"transform","transform":{"type":"mbel-record","filter":"true","key":"payload.k"}},{"id":"m","kind":"merge","mode":"barrier"},{"id":"out","kind":"sink","sink":{"type":"stdout"}}],"edges":[{"from":"\$source","to":"a","when":"payload.side == \"a\""},{"from":"\$source","to":"b","when":"payload.side == \"b\""},{"from":"a","to":"m"},{"from":"b","to":"m"},{"from":"m","to":"out"}]}}}
JSON
if "$EXE" pipeline run --spec "$WORK/barrier-col.json" --data-dir "$WORK/d-col-barrier" \
    --engine columnar > "$WORK/bcol.out" 2> "$WORK/bcol.err"; then
  fail "5: barrier merge graph accepted --engine columnar"
fi
grep -qF 'engine columnar:' "$WORK/bcol.err" &&
  grep -qF 'barrier merge uses durable host state' "$WORK/bcol.err" ||
  { cat "$WORK/bcol.err" >&2; fail "5: barrier columnar refusal did not name the boundary"; }
printf '{"v":7}\n' > "$WORK/legacy-in.jsonl"
cat > "$WORK/legacy.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-legacy"},"spec":{"source":{"type":"file","path":"$WORK/legacy-in.jsonl"},"topic":{"name":"dag-legacy-in"},"sink":{"type":"stdout"}}}
JSON
"$EXE" pipeline run --spec "$WORK/legacy.json" --data-dir "$WORK/d-legacy" \
  > "$WORK/legacy.out" 2> "$WORK/legacy.err" ||
  { tail -15 "$WORK/legacy.err" >&2; fail "5: legacy linear run failed"; }
grep -qF '{"v":7}' "$WORK/legacy.out" ||
  { cat "$WORK/legacy.out" >&2; fail "5: legacy output changed"; }
pass "5: eligible graph runs columnar with row-identical sinks/drops; barrier graph columnar is refused by name; legacy linear run is unchanged"

echo "E2E-P215-DAG-BRANCH: $PASS/5 passed"
