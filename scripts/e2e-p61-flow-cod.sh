#!/bin/bash
# E2E-P61-FLOW-COD: FlowSpec v1 (M1) end-to-end — COD consecutive alert.
#
# The gate proves the authoring surface a user sees:
#   FlowSpec (schema + source + consecutive rule + result + webhook subscription)
#     -> flow plan (rule compiled to catalog operator id@version + resolved wasm)
#     -> flow apply (runtime compute + dispatch tasks in the task set)
#     -> flow run   (supervises the existing `pipeline run` children)
#     -> result log (append-only) -> webhook (HTTP POST, Authorization expanded)
#
# Scenarios (all against a real local HTTP fixture server):
#   1. plan shows std.keyfield + std.threshold-run@1.0.0 and the dispatch task
#   2. unknown flow field is refused with a named diagnostics (fail-closed)
#   3. 8 consecutive hourly COD > 300 samples -> FIRING once; next <= 300 -> RESOLVED
#   4. a restart replays state/progress and posts nothing again (no duplicate)
#   5. state survives a re-apply between two runs (4 + rest -> same two alerts)
#   6. a missing hourly bucket breaks the run: no alert
#   7. a same-bucket duplicate does not advance the count; bad quality breaks it
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p61.XXXXXX)"
PORT="${MOONFLUX_P61_PORT:-18592}"
PASS=0
SERVER_PID=""
FLOW_PID=""

fail() {
  echo "E2E-P61-FLOW-COD FAIL: $*" >&2
  [ -f "$WORK/flow.err" ] && tail -5 "$WORK/flow.err" >&2
  exit 1
}
pass() { echo "E2E-P61-FLOW-COD PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  [ -n "$FLOW_PID" ] && { kill -9 "$FLOW_PID" 2>/dev/null; wait "$FLOW_PID" 2>/dev/null; }
  [ -n "$SERVER_PID" ] && { kill -9 "$SERVER_PID" 2>/dev/null; wait "$SERVER_PID" 2>/dev/null; }
  rm -rf "$WORK"
}
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build the operator modules"; }

# ---- local webhook fixture: requires the auth header, logs every POST ----
printf '{"ok":true}\n' > "$WORK/hook-body.json"
: > "$WORK/hook.log"
: > "$WORK/hook-posts.txt"
python3 "$ROOT/scripts/http_fixture_server.py" --port "$PORT" \
  --body "$WORK/hook-body.json" --log "$WORK/hook.log" \
  --post-log "$WORK/hook-posts.txt" \
  --require "Authorization=Bearer test-token" > "$WORK/server.log" 2>&1 &
SERVER_PID=$!
for _ in $(seq 1 80); do
  grep -q "fixture server on" "$WORK/server.log" 2>/dev/null && break
  sleep 0.1
done
grep -q "fixture server on" "$WORK/server.log" || { cat "$WORK/server.log" >&2; fail "webhook fixture did not start"; }

# ---- generate flow variants + fixtures in the work dir ----
python3 - "$ROOT/examples/flows/cod-alert/flow.json" "$WORK" "$PORT" <<'PY'
import copy, json, os, sys
base = json.load(open(sys.argv[1], encoding="utf-8"))
work = sys.argv[2]
port = int(sys.argv[3])
samples = [json.loads(l) for l in open(os.path.join(os.path.dirname(sys.argv[1]), "samples.jsonl"), encoding="utf-8") if l.strip()]

def write_jsonl(name, rows):
    p = os.path.join(work, name)
    with open(p, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return p

def variant(name, flow_id, sample_path):
    f = copy.deepcopy(base)
    f["id"] = flow_id
    f["sources"]["cod_samples"]["connector"]["path"] = sample_path
    f["execution"]["state"]["topic"] = flow_id + "-state"
    f["results"]["cod-alerts"]["store"][0]["name"] = flow_id + ".alerts"
    f["results"]["cod-alerts"]["subscriptions"][0]["to"]["url"] = f"http://127.0.0.1:{port}/hook"
    p = os.path.join(work, name + ".flow.json")
    json.dump(f, open(p, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    return p

main_samples = write_jsonl("main.jsonl", samples)
variant("main", "cod-alert", main_samples)

# missing 12:00 bucket -> 11:00 to 13:00 is a gap (breaks the run)
gap_rows = [r for i, r in enumerate(samples) if i != 4]
gap_samples = write_jsonl("gap.jsonl", gap_rows)
variant("gap", "cod-alert-gap", gap_samples)

# sem: 7 exceeds, duplicate of the 7th hour, bad-quality hour, then 7 exceeds.
sem = []
for i in range(7):
    sem.append({"point": "CN_in_COD", "cod": 320.0 + i, "ts": f"2026-12-27T{8+i:02d}:00:00Z", "quality": "good"})
sem.append({"point": "CN_in_COD", "cod": 350.0, "ts": "2026-12-27T14:00:00Z", "quality": "good"})
sem.append({"point": "CN_in_COD", "cod": 350.0, "ts": "2026-12-27T15:00:00Z", "quality": "bad"})
for i in range(7):
    sem.append({"point": "CN_in_COD", "cod": 320.0 + i, "ts": f"2026-12-27T{16+i:02d}:00:00Z", "quality": "good"})
sem_samples = write_jsonl("sem.jsonl", sem)
variant("sem", "cod-alert-sem", sem_samples)

# split: same flow id, part A first then re-apply with part B (state continues)
part_a = write_jsonl("part-a.jsonl", samples[:4])
part_b = write_jsonl("part-b.jsonl", samples[4:])
variant("split-a", "cod-alert-split", part_a)
variant("split-b", "cod-alert-split", part_b)

# an invalid document (unknown top-level field)
bad = copy.deepcopy(base)
bad["mystery"] = True
json.dump(bad, open(os.path.join(work, "bad.flow.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=2)
PY

# ---- helper: run a flow (supervisor) and stop it with SIGTERM -------------
start_flow() { # $1 flow id, $2 data dir
  ALERT_TOKEN=test-token "$EXE" flow run --name "$1" --data-dir "$2" --cli "$EXE" \
    >> "$WORK/flow.out" 2>> "$WORK/flow.err" &
  FLOW_PID=$!
}
stop_flow() {
  kill -TERM "$FLOW_PID" 2>/dev/null
  wait "$FLOW_PID" 2>/dev/null
  FLOW_PID=""
}
wait_posts() { # $1 expected non-empty line count
  for _ in $(seq 1 120); do
    [ "$(grep -c . "$WORK/hook-posts.txt" 2>/dev/null)" -ge "$1" ] && return 0
    sleep 0.1
  done
  return 1
}
post_count() { grep -c . "$WORK/hook-posts.txt" 2>/dev/null || true; }
result_count() { "$EXE" consume --topic "$1" --from 0 --data-dir "$2" 2>/dev/null | wc -l | tr -d ' '; }

# ---- 1. flow plan compiles the rule into catalog operators ----
PLAN="$("$EXE" flow plan --file "$WORK/main.flow.json" 2>&1)" || fail "1: flow plan failed: $PLAN"
printf '%s\n' "$PLAN" | grep -q "std.threshold-run@1.0.0" || fail "1: threshold-run missing from plan"
printf '%s\n' "$PLAN" | grep -q "std.keyfield@1.0.0" || fail "1: keyfield missing from plan"
printf '%s\n' "$PLAN" | grep -q "topic cod-alert.alerts" || fail "1: result topic missing from plan"
printf '%s\n' "$PLAN" | grep -q "dispatch    cod-alert-d0 -> webhook" || fail "1: dispatch task missing from plan"
pass "1. flow plan: consecutive rule -> std.keyfield + std.threshold-run@1.0.0, topic result, webhook dispatch"

# ---- 2. unknown field is refused by name ----
if "$EXE" flow plan --file "$WORK/bad.flow.json" > "$WORK/bad.out" 2>&1; then
  fail "2: an unknown flow field was accepted"
fi
grep -q "unknown-field" "$WORK/bad.out" || fail "2: refusal does not name unknown-field: $(cat "$WORK/bad.out")"
pass "2. unknown FlowSpec field refused at plan time"

# ---- 3. operator catalog/list/describe knows threshold-run ----
"$EXE" operator list > "$WORK/oplist.txt" 2>&1 || fail "3: operator list failed"
grep -q "operator-threshold-run	builtin	std.threshold-run@1.0.0	stateful	builtin" "$WORK/oplist.txt" ||
  { cat "$WORK/oplist.txt" >&2; fail "3: threshold-run not listed builtin/catalogued"; }
"$EXE" operator describe --operator std.threshold-run@1.0.0 > "$WORK/opdesc.txt" 2>&1 ||
  { cat "$WORK/opdesc.txt" >&2; fail "3: describe by id@version failed"; }
grep -q "module      builtin" "$WORK/opdesc.txt" || fail "3: describe did not say module builtin"
pass "3. operator list/describe resolve std.threshold-run@1.0.0 as a compiled-in builtin"

# ---- 4. main scenario: 8 consecutive >300 -> FIRING, recovery -> RESOLVED ----
DATA="$WORK/data-main"
ALERT_TOKEN=test-token "$EXE" flow apply --file "$WORK/main.flow.json" --data-dir "$DATA" > "$WORK/apply-main.out" 2>&1 ||
  { cat "$WORK/apply-main.out" >&2; fail "4: flow apply failed"; }
start_flow cod-alert "$DATA"
wait_posts 2 || fail "4: webhook did not receive FIRING + RESOLVED"
stop_flow
python3 - "$WORK/hook-posts.txt" <<'PY' || fail "4: alert bodies are wrong"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 2, f"expected 2 posts, got {len(rows)}"
f, r = rows
assert f["schema"] == "moonflux.alert.v1"
assert f["status"] == "FIRING" and f["type"] == "COD_CONSECUTIVE_EXCEED", f
assert f["point"] == "CN_in_COD" and f["count"] == 8 and f["value"] == 342, f
assert f["threshold"] == 300 and f["firstAt"] == "2026-12-27T08:00:00.000Z" and f["lastAt"] == "2026-12-27T15:00:00.000Z", f
assert r["status"] == "RESOLVED" and r["type"] == "COD_RECOVERED", r
assert r["count"] == 8 and r["value"] == 290 and r["alertId"] == f["alertId"], r
PY
[ "$(result_count cod-alert.alerts "$DATA")" = "2" ] || fail "4: result topic should hold exactly 2 result events"
"$EXE" consume --topic cod-alert-state --from 0 --data-dir "$DATA" 2>/dev/null |
  grep -v "__moonflux_progress__" | grep -v "__moonflux_host__" |
  tail -1 | grep -q "v=2;.*count=1;" ||
  fail "4: state after recovery+one exceed should be threshold state v=2 with count=1"
pass "4. 8 consecutive hourly COD>300 -> FIRING (count=8), next <=300 -> RESOLVED; result log has 2 events"

# ---- 5. restart: no duplicate delivery, state replays ----
BEFORE="$(post_count)"
start_flow cod-alert "$DATA"
sleep 1.2
stop_flow
AFTER="$(post_count)"
[ "$BEFORE" = "2" ] && [ "$AFTER" = "2" ] || fail "5: restart re-posted an alert ($BEFORE -> $AFTER)"
pass "5. restart replayed state/progress and posted nothing again"

# ---- 6. state survives a re-apply between two runs (4 + rest = same alerts) ----
SDATA="$WORK/data-split"
ALERT_TOKEN=test-token "$EXE" flow apply --file "$WORK/split-a.flow.json" --data-dir "$SDATA" > /dev/null 2>&1 || fail "6: apply A failed"
start_flow cod-alert-split "$SDATA"
sleep 1.0
stop_flow
[ "$(post_count)" = "2" ] || fail "6: first 4 samples must not alert"
ALERT_TOKEN=test-token "$EXE" flow apply --file "$WORK/split-b.flow.json" --data-dir "$SDATA" > /dev/null 2>&1 || fail "6: apply B failed"
start_flow cod-alert-split "$SDATA"
wait_posts 4 || fail "6: second half did not continue the run to FIRING+RESOLVED"
stop_flow
[ "$(post_count)" = "4" ] || fail "6: expected exactly 2 new posts after the second run"
[ "$(result_count cod-alert-split.alerts "$SDATA")" = "2" ] || fail "6: split run should have 2 result events"
pass "6. state continued across re-apply (4 + rest -> the same FIRING + RESOLVED pair)"

# ---- 7. missing hourly bucket breaks the run: no alert ----
GDATA="$WORK/data-gap"
ALERT_TOKEN=test-token "$EXE" flow apply --file "$WORK/gap.flow.json" --data-dir "$GDATA" > /dev/null 2>&1 || fail "7: apply failed"
start_flow cod-alert-gap "$GDATA"
sleep 1.4
stop_flow
[ "$(post_count)" = "4" ] || fail "7: a gap still fired an alert"
[ "$(result_count cod-alert-gap.alerts "$GDATA")" = "0" ] || fail "7: a gap produced result events"
pass "7. a missing hourly bucket reset the run; no alert"

# ---- 8. duplicate within a bucket does not advance; bad quality breaks ----
MDATA="$WORK/data-sem"
ALERT_TOKEN=test-token "$EXE" flow apply --file "$WORK/sem.flow.json" --data-dir "$MDATA" > /dev/null 2>&1 || fail "8: apply failed"
start_flow cod-alert-sem "$MDATA"
sleep 1.5
stop_flow
[ "$(post_count)" = "4" ] || fail "8: duplicate/bad-quality scenario fired an alert"
[ "$(result_count cod-alert-sem.alerts "$MDATA")" = "0" ] || fail "8: duplicate/bad-quality scenario produced result events"
pass "8. same-bucket duplicate ignored and bad-quality sample broke the run; no alert"

echo "E2E-P61-FLOW-COD: $PASS passed"
