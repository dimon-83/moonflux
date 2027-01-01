#!/bin/bash
# E2E-P211-EVENT-TIME-WATERMARK: A0 opt-in host event-time watermark.
# A continuously busy topic source has no idle window and no EOF; the host
# reads the configured top-level field from each primary record, tracks the
# running maximum, and commits W = max_event_ts - max_out_of_orderness_ms
# through the existing watermark control channel.
#
#   1. busy-stream TTL (epoch_ms): no idle/EOF, key a is tombstoned once W
#      passes last_ts + key_ttl_ms; state records W=9000.
#   2. busy-stream absent (iso8601): p1 gets one TIMEOUT at its deadline once
#      W advances; the later p2 does not.
#   3. malformed event_time policy is refused at plan/apply by name.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p211.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P211-EVENT-TIME-WATERMARK FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P211-EVENT-TIME-WATERMARK PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_lines() { # file n
  local i=0
  while [ "$i" -lt 200 ]; do
    [ "$(wc -l < "$1" 2>/dev/null | tr -d ' ')" = "$2" ] && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
state_has() { # state-file phase substring [needle]
  python3 - "$1" "$2" "$3" "${4:-}" <<'PY'
import json, sys
state, phase, needle, extra = sys.argv[1], sys.argv[2], sys.argv[3], (sys.argv[4] if len(sys.argv) > 4 else "")
for line in open(state):
    if not line.strip():
        continue
    p = line.rstrip("\n").split("\t")
    if len(p) < 4:
        continue
    key, value = p[2], p[3]
    if needle not in key:
        continue
    if phase == "tombstone":
        if value == "":
            raise SystemExit(0)
    elif phase == "wm":
        try:
            v = json.loads(value)
        except Exception:
            continue
        if v.get("wm") == int(extra):
            raise SystemExit(0)
raise SystemExit(1)
PY
}

# ---- 1. busy-stream TTL (epoch_ms) ----------------------------------------
cat > "$WORK/ttl.jsonl" <<'JSON'
{"ts":1000,"v":"a"}
{"ts":1500,"v":"a"}
{"ts":10000,"v":"b"}
JSON
"$EXE" produce --topic p211-ttl-in --file "$WORK/ttl.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "1: could not seed p211-ttl-in"
cat > "$WORK/ttl-spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p211-ttl"},
  "spec": {
    "source": {"type": "topic", "name": "p211-ttl-in", "from": "beginning"},
    "topic": {"name": "p211-ttl-in"},
    "transforms": [
      {"type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field": "v"}},
      {"type": "builtin", "operator": "std.counter@1.0.0", "config": {"time_field": "ts", "key_ttl_ms": 1000, "late": "drop"}}
    ],
    "state": {"topic": "p211-ttl-state"},
    "watermark": {"event_time": {"field": "ts", "format": "epoch_ms", "max_out_of_orderness_ms": 1000}},
    "sink": {"type": "stdout"}
  }
}
JSON
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/ttl-spec.json" > "$WORK/ttl.out" 2> "$WORK/ttl.err" &
PIDS="$PIDS $!"
wait_lines "$WORK/ttl.out" 3 ||
  { cat "$WORK/ttl.out" >&2; tail -8 "$WORK/ttl.err" >&2; fail "1: initial counts were not emitted"; }
[ "$(cat "$WORK/ttl.out" | tr '\n' ',')" = "1,2,1," ] ||
  { cat "$WORK/ttl.out" >&2; fail "1: initial counts are not 1,2,1"; }
FOUND=no
for _ in $(seq 1 150); do
  "$EXE" consume --topic p211-ttl-state --from 0 --data-dir "$WORK/d" 2>/dev/null > "$WORK/ttl.state" || true
  if state_has "$WORK/ttl.state" tombstone "__moonflux_op__/p211-ttl/1/a"; then FOUND=yes; break; fi
  sleep 0.1
done
[ "$FOUND" = "yes" ] ||
  { cat "$WORK/ttl.state" >&2; fail "1: event-time watermark did not tombstone expired key a"; }
state_has "$WORK/ttl.state" wm "__moonflux_op__/p211-ttl/1/b" 9000 ||
  { cat "$WORK/ttl.state" >&2; fail "1: key b's state does not record the committed watermark 9000"; }
pass "1. busy-stream TTL expired key a and recorded watermark 9000 (no idle/EOF)"

# ---- 2. busy-stream absent (iso8601) --------------------------------------
cat > "$WORK/absent.jsonl" <<'JSON'
{"ts":"1970-01-01T00:00:01.000Z","dev":"p1"}
{"ts":"1970-01-01T00:00:10.000Z","dev":"p2"}
JSON
"$EXE" produce --topic p211-absent-in --file "$WORK/absent.jsonl" --data-dir "$WORK/d" >/dev/null 2>&1 ||
  fail "2: could not seed p211-absent-in"
cat > "$WORK/absent-spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p211-absent"},
  "spec": {
    "source": {"type": "topic", "name": "p211-absent-in", "from": "beginning"},
    "topic": {"name": "p211-absent-in"},
    "transforms": [
      {"type": "builtin", "operator": "std.keyfield@1.0.0", "config": {"field": "dev"}},
      {"type": "builtin", "operator": "std.timeout@1.0.0", "config": {"time_field": "ts", "time_format": "iso8601", "timeout_ms": 1000, "late": "drop"}}
    ],
    "state": {"topic": "p211-absent-state"},
    "watermark": {"event_time": {"field": "ts", "format": "iso8601", "max_out_of_orderness_ms": 1000}},
    "sink": {"type": "stdout"}
  }
}
JSON
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/absent-spec.json" > "$WORK/absent.out" 2> "$WORK/absent.err" &
PIDS="$PIDS $!"
wait_lines "$WORK/absent.out" 1 ||
  { cat "$WORK/absent.out" >&2; tail -8 "$WORK/absent.err" >&2; fail "2: busy-stream TIMEOUT was not emitted"; }
sleep 0.5
python3 - "$WORK/absent.out" <<'PY' || fail "2: absent output is wrong"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
assert len(rows) == 1, rows
r = rows[0]
assert r["schema"] == "moonflux.timeout.v1", r
assert r["group"] == "p1" and r["status"] == "TIMEOUT", r
assert r["deadline"] == 2000 and r["watermark"] == 9000 and r["trigger"] == "watermark", r
PY
pass "2. busy-stream absent emitted one TIMEOUT for p1 at deadline 2000 from watermark 9000"

# ---- 3. malformed policy is refused by name ------------------------------
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
base = json.load(open(w + "/ttl-spec.json"))
cases = {
    "no-field": {"event_time": {"format": "epoch_ms", "max_out_of_orderness_ms": 1}},
    "bad-format": {"event_time": {"field": "ts", "format": "seconds", "max_out_of_orderness_ms": 1}},
    "negative": {"event_time": {"field": "ts", "format": "epoch_ms", "max_out_of_orderness_ms": -1}},
    "unknown-key": {"event_time": {"field": "ts", "format": "epoch_ms", "max_out_of_orderness_ms": 1, "policy": "x"}},
}
for name, wm in cases.items():
    d = json.loads(json.dumps(base))
    d["spec"]["watermark"] = wm
    d["metadata"]["name"] = "p211-bad-" + name
    json.dump(d, open(f"{w}/bad-{name}.json", "w"))
PY
for name in no-field bad-format negative unknown-key; do
  if "$EXE" pipeline apply -f "$WORK/bad-$name.json" --data-dir "$WORK/bad-d" > "$WORK/bad-$name.out" 2>&1; then
    cat "$WORK/bad-$name.out" >&2
    fail "3: malformed event_time ($name) was accepted"
  fi
done
grep -q "event_time.field" "$WORK/bad-no-field.out" ||
  { cat "$WORK/bad-no-field.out" >&2; fail "3: missing field was not named"; }
grep -q "event_time.format" "$WORK/bad-bad-format.out" ||
  { cat "$WORK/bad-bad-format.out" >&2; fail "3: bad format was not named"; }
grep -q "event_time.max_out_of_orderness_ms" "$WORK/bad-negative.out" ||
  { cat "$WORK/bad-negative.out" >&2; fail "3: negative out-of-orderness was not named"; }
pass "3. malformed event_time policy (missing field, bad format, negative, unknown key) is refused by name"

echo "E2E-P211-EVENT-TIME-WATERMARK: $PASS/3 passed"
