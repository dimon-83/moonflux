#!/usr/bin/env bash
# E2E-P189-RESULT-BUS: Result Bus R1 — result log, Projection Gate and MQTT
# projection. Contract: docs/result-bus.md (decision 293).
#
# The flow under test is the COD consecutive alert (8 hourly samples > 300 ->
# FIRING, recovery -> RESOLVED). The independent peers are
# scripts/mqtt_test_broker.py (--route: it forwards live PUBLISHes to matching
# subscribers and records the publisher-side wire facts) and
# scripts/mqtt_result_consumer.py (the external notification system's durable
# consumer stub: subscribe, PUBACK, dedupe by event_id, persist a seen set).
#
# Legs:
#   1. plan/validation: `flow plan` shows the projector (<id>-p0), MQTT topic
#      moonflux/v1/results/prod/stock/<pipeline>, policy version and ledger
#      topic; unknown match field, unsupported on_policy_change, result_bus
#      with two results on one rule, and ledger==result topic are refused at
#      plan time.
#   2. end-to-end + gate + byte identity: apply (projection task in the flow
#      record and task set), run compute + projector, broker sees exactly the
#      two notification-worthy events on the exact topic with qos=1 retain=0,
#      each payload byte-identical to the result log `value`; the local
#      consumer stub receives the same events through the broker, PUBACKs them
#      and accepts two unique event_ids; the ledger has one
#      moonflux.projection.v1 record per valid event with the plan's
#      policy_version.
#   3. gate configurable (multi-rule flow + two small flows): rule-level
#      notify:false is retained in the result log but not published and the
#      ledger says event:notify-false; an exclude rule wins over include; an
#      include rule that does not match leaves the event in the log with
#      projected=false; default:false keeps non-matching events out of MQTT;
#      env=backtest refuses projection even when the policy includes it
#      (ledger reason env:backtest, MQTT gets nothing); multi-rule MQTT topics
#      use the compute task name (<flow>-r<i>); default ledger topic is
#      <result-topic>.projection.
#   4. ledger + policy version + new-events-only: re-applying the same policy
#      keeps policy_version; applying a changed policy changes it; a second
#      sample cycle produces new events only: old events are not re-evaluated
#      or re-published, old ledger records keep the old policy_version and new
#      records carry the new one (new FIRING default-false, new RESOLVED
#      include:resolved).
#   5. restart / at-least-once: `flow run` restart resumes the projector from
#      its state (compute replays with late=drop) and publishes nothing again;
#      then the broker is stopped, a third cycle accumulates in the result log
#      while the projector retries without writing the ledger or advancing its
#      cursor, and when the broker returns the projector catches up and
#      delivers exactly the newly matching event; a final restart is again
#      duplicate-free.
#
# Hermetic: unique high ports (overridable), per-run mktemp dir, bounded waits,
# no hardcoded long sleeps, cleanup trap plus scripts/gate-reap.sh (exact temp
# path token, TERM then KILL). python3 stdlib only.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || EXE="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
[ -x "$EXE" ] || { echo "cli executable not found; run: moon build --target native" >&2; exit 1; }

WORK="$(mktemp -d /tmp/moonflux-p189.XXXXXX)"
FIX="$WORK/fixtures"
mkdir -p "$FIX"
PORT_MAIN="${MOONFLUX_P189_PORT:-19811}"
PORT_GATE="${MOONFLUX_P189_GATE_PORT:-19812}"
PASS=0

DATA_MAIN="$WORK/data-main"
DATA_GATE="$WORK/data-gate"
DATA_GATE_DEFAULT="$WORK/data-gate-default"
DATA_GATE_BACKTEST="$WORK/data-gate-backtest"

MAIN_BROKER_PID=""
MAIN_CONSUMER_PID=""
GATE_BROKER_PID=""
FLOW_PID=""

fail() {
  echo "E2E-P189-RESULT-BUS FAIL: $*" >&2
  if [ -f "$WORK/flow-main.err" ]; then tail -8 "$WORK/flow-main.err" >&2; fi
  for f in "$DATA_MAIN/logs/cod-alert-p0.stderr" "$DATA_MAIN/logs/cod-alert.stderr" \
           "$DATA_GATE/logs/"*.stderr "$DATA_GATE_DEFAULT/logs/"*.stderr \
           "$DATA_GATE_BACKTEST/logs/"*.stderr; do
    [ -f "$f" ] && { echo "--- $f" >&2; tail -6 "$f" >&2; }
  done
  for f in "$WORK/main-broker.facts" "$WORK/gate-broker.facts" "$WORK/main-consumer.facts.json" \
           "$WORK/main-consumer2.facts.json"; do
    [ -f "$f" ] && { echo "--- $f" >&2; tail -12 "$f" >&2; }
  done
  exit 1
}
pass() { echo "E2E-P189-RESULT-BUS PASS: $*"; PASS=$((PASS + 1)); }

cleanup() {
  stop_pid "${FLOW_PID:-}"
  stop_pid "${MAIN_CONSUMER_PID:-}"
  stop_pid "${MAIN_BROKER_PID:-}"
  stop_pid "${GATE_BROKER_PID:-}"
  if [ -n "${WORK:-}" ]; then
    GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
    rm -rf "$WORK"
  fi
}
trap cleanup EXIT

stop_pid() { # verified pid we started: TERM, bounded wait, KILL, reap
  local pid="${1:-}" i=0
  [ -n "$pid" ] || return 0
  kill -0 "$pid" 2>/dev/null || { wait "$pid" 2>/dev/null || true; return 0; }
  kill -TERM "$pid" 2>/dev/null || true
  while [ "$i" -lt 80 ]; do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
    i=$((i + 1))
  done
  kill -KILL "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

stop_flow() { # supervisor: TERM lets it stop its children; reap stragglers by data dir
  local pid="${FLOW_PID:-}"
  [ -n "$pid" ] || return 0
  stop_pid "$pid"
  FLOW_PID=""
}

reap_data() { # exact temp-path token + the data dir made unique to this leg
  GATE_REAP_TARGET="$WORK" GATE_REAP_MATCH="$1" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
}

wait_until() { # desc, tenths, command...
  local desc="$1" tenths="$2"
  shift 2
  local i=0
  while [ "$i" -lt "$tenths" ]; do
    if "$@"; then return 0; fi
    sleep 0.1
    i=$((i + 1))
  done
  echo "E2E-P189-RESULT-BUS: timed out waiting for $desc" >&2
  return 1
}

WAIT_RC=0
wait_pid() { # pid, tenths: wait for a tracked child to exit on its own
  local pid="$1" tenths="${2:-100}" i=0
  while [ "$i" -lt "$tenths" ]; do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
    i=$((i + 1))
  done
  if kill -0 "$pid" 2>/dev/null; then return 1; fi
  WAIT_RC=0
  wait "$pid" 2>/dev/null || WAIT_RC=$?
  return 0
}

result_count() { "$EXE" consume --topic "$1" --from 0 --data-dir "$2" 2>/dev/null | wc -l | tr -d ' '; }
json_num() { # facts file, key (top-level integer)
  [ -f "$1" ] && sed -n "s/.*\"$2\": \([0-9][0-9]*\).*/\1/p" "$1" | head -1 || true
}
received_lines() { [ -f "$1" ] && wc -l < "$1" | tr -d ' ' || echo 0; }
publish_details() { [ -f "$1" ] && grep -c '^publish_detail ' "$1" || true; }
port_listen() { lsof -nP -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1; }

wait_listen() { # port, tenths
  local port="$1" tenths="${2:-80}" i=0
  while [ "$i" -lt "$tenths" ]; do
    port_listen "$port" && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}

plan_check() { # plan-file, projector, expected mqtt topic, expected ledger -> prints policy version
  python3 - "$1" "$2" "$3" "$4" <<'PY'
import re
import sys

text = open(sys.argv[1], encoding="utf-8").read()
name, topic, ledger = sys.argv[2], sys.argv[3], sys.argv[4]
pat = (
    r"^projection\s+"
    + re.escape(name)
    + r"\s+->\s+mqtt\s+"
    + re.escape(topic)
    + r"\s+\(policy\s+(sha1:[0-9a-f]{12}),\s+ledger\s+"
    + re.escape(ledger)
    + r"\)\s*$"
)
for line in text.splitlines():
    m = re.search(pat, line)
    if m:
        print(m.group(1))
        sys.exit(0)
sys.stderr.write(
    "no projection line for projector=%s topic=%s ledger=%s in plan:\n%s\n"
    % (name, topic, ledger, text)
)
sys.exit(1)
PY
}

for port in "$PORT_MAIN" "$PORT_GATE"; do
  if port_listen "$port"; then fail "port $port is already in use"; fi
done

"$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 ||
  { tail -20 "$WORK/build.log" >&2; fail "could not build the operator modules"; }

# ---- fixtures: two more alert cycles, FlowSpec variants, shared checklib ----
python3 - "$ROOT" "$FIX" "$PORT_MAIN" "$PORT_GATE" <<'PY'
import copy
import json
import os
import sys
from datetime import datetime, timedelta

root, fix, port_main, port_gate = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])

base = json.load(open(os.path.join(root, "examples/flows/cod-alert/flow.json"), encoding="utf-8"))
samples = [
    json.loads(line)
    for line in open(os.path.join(root, "examples/flows/cod-alert/samples.jsonl"), encoding="utf-8")
    if line.strip()
]


def write_jsonl(name, rows):
    path = os.path.join(fix, name)
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    return path


def write_json(name, obj):
    path = os.path.join(fix, name)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False, indent=2)
    return path


def at(base_dt, hours):
    return (base_dt + timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")


def sample(dt, cod, quality="good"):
    return {"point": "CN_in_COD", "cod": float(cod), "ts": dt, "quality": quality}


main_samples = write_jsonl("samples-main.jsonl", samples)

# Cycle 2: a low sample at 18:00 resets the run left open by 17:00; then eight
# consecutive exceeds 19:00..02:00 -> FIRING, low at 03:00 -> RESOLVED.
c2base = datetime(2026, 12, 27, 18, 0, 0)
cycle2 = [sample(at(c2base, 0), 280.0)]
cycle2 += [sample(at(c2base, 1 + i), 320.0 + i) for i in range(8)]
cycle2 += [sample(at(c2base, 9), 290.0)]
write_jsonl("cycle2.jsonl", cycle2)

# Cycle 3: eight consecutive exceeds 04:00..11:00 -> FIRING, low at 12:00 ->
# RESOLVED. Continues the state after cycle 2 (last bucket 03:00).
c3base = datetime(2026, 12, 28, 4, 0, 0)
cycle3 = [sample(at(c3base, i), 320.0 + i) for i in range(8)]
cycle3 += [sample(at(c3base, 8), 290.0)]
write_jsonl("cycle3.jsonl", cycle3)

EVENT_MAP = {
    "kind": "alert",
    "severity": "warning",
    "title": "COD 连续超标预警",
    "labels": {"market": "cn"},
}


def rule_for(notify=None):
    rule = copy.deepcopy(base["rules"]["cod_run"])
    rule["late"] = "drop"  # restart replays old buckets are dropped, not errors
    if notify is not None:
        rule["notify"] = notify
    return rule


def single_flow(flow_id, source_path, store_name, state_topic, bus):
    flow = copy.deepcopy(base)
    flow["id"] = flow_id
    flow["sources"]["cod_samples"]["connector"]["path"] = source_path
    flow["results"]["cod-alerts"]["store"][0]["name"] = store_name
    flow["results"]["cod-alerts"]["subscriptions"] = []
    flow["execution"]["state"]["topic"] = state_topic
    flow["rules"]["cod_run"] = rule_for({"enabled": True, "reason": "critical-cod"})
    flow["result_bus"] = bus
    return flow


def bus(port, policy, env="prod", tenant="stock", ledger_topic=None):
    rb = {
        "env": env,
        "tenant": tenant,
        "mqtt": {"url": "mqtt://127.0.0.1:%d" % port},
        "policy": policy,
        "event": copy.deepcopy(EVENT_MAP),
    }
    if ledger_topic is not None:
        rb["ledger_topic"] = ledger_topic
    return rb


V1_POLICY = {
    "include": [{"name": "alerts", "match": {"kind": ["alert"], "status": ["FIRING", "RESOLVED"]}}],
    "exclude": [{"name": "no-backtest", "match": {"env": ["backtest", "test"]}}],
    "default": False,
}
V2_POLICY = {
    "include": [{"name": "resolved-only", "match": {"kind": ["alert"], "status": ["RESOLVED"]}}],
    "exclude": [{"name": "no-backtest", "match": {"env": ["backtest", "test"]}}],
    "default": False,
}

main_v1 = single_flow(
    "cod-alert",
    main_samples,
    "cod-alert.alerts",
    "cod-alert-state",
    bus(port_main, V1_POLICY, ledger_topic="cod-alert.alerts.projection"),
)
write_json("main-v1.flow.json", main_v1)

main_v2 = single_flow(
    "cod-alert",
    os.path.join(fix, "cycle2.jsonl"),
    "cod-alert.alerts",
    "cod-alert-state",
    bus(port_main, V2_POLICY, ledger_topic="cod-alert.alerts.projection"),
)
write_json("main-v2.flow.json", main_v2)

main_v3 = single_flow(
    "cod-alert",
    os.path.join(fix, "cycle3.jsonl"),
    "cod-alert.alerts",
    "cod-alert-state",
    bus(port_main, V2_POLICY, ledger_topic="cod-alert.alerts.projection"),
)
write_json("main-v3.flow.json", main_v3)

# Multi-rule flow: results are sorted by name before tasks are derived, so
# alert-out -> r_alert (gate-r0) and quiet-out -> r_quiet (gate-r1).
gate_policy = {
    "include": [
        {"name": "firing", "match": {"kind": ["alert"], "status": ["FIRING"]}},
        {"name": "signals", "match": {"kind": ["signal"]}},
    ],
    "exclude": [{"name": "no-resolved", "match": {"kind": ["alert"], "status": ["RESOLVED"]}}],
    "default": False,
}
gate = {
    "version": 1,
    "id": "gate",
    "title": "gate semantics",
    "mode": "stream",
    "schemas": copy.deepcopy(base["schemas"]),
    "sources": {
        "cod_samples": {
            "connector": {"type": "file", "path": main_samples},
            "schema": "CodSample",
            "key": ["point"],
            "eventTime": "ts",
            "timeFormat": "iso8601",
        }
    },
    "rules": {
        "r_alert": rule_for({"enabled": True, "reason": "critical-cod"}),
        "r_quiet": rule_for({"enabled": False, "reason": "informational"}),
    },
    "results": {
        "alert-out": {
            "input": "r_alert",
            "schema": "CodAlert",
            "key": "alertId",
            "store": [{"type": "topic", "name": "gate.alerts"}],
            "subscriptions": [],
        },
        "quiet-out": {
            "input": "r_quiet",
            "schema": "CodAlert",
            "key": "alertId",
            "store": [{"type": "topic", "name": "gate.quiet"}],
            "subscriptions": [],
        },
    },
    "execution": {"state": {"topic": "gate-state"}},
    "result_bus": bus(port_gate, gate_policy),
}
write_json("gate.flow.json", gate)

gate_default_policy = {
    "include": [{"name": "firing", "match": {"kind": ["alert"], "status": ["FIRING"]}}],
    "exclude": [{"name": "no-backtest", "match": {"env": ["backtest", "test"]}}],
    "default": False,
}
gate_default = single_flow(
    "gate-default",
    main_samples,
    "gate-default.alerts",
    "gate-default-state",
    bus(port_gate, gate_default_policy),
)
write_json("gate-default.flow.json", gate_default)

gate_backtest_policy = {
    "include": [{"name": "alerts", "match": {"kind": ["alert"], "status": ["FIRING", "RESOLVED"]}}],
    "default": False,
}
gate_backtest = single_flow(
    "gate-backtest",
    main_samples,
    "gate-backtest.alerts",
    "gate-backtest-state",
    bus(port_gate, gate_backtest_policy, env="backtest"),
)
write_json("gate-backtest.flow.json", gate_backtest)

# ---- invalid plans ----
bad_match = copy.deepcopy(main_v1)
bad_match["result_bus"]["policy"]["include"][0]["match"]["mood"] = ["happy"]
write_json("bad-match.flow.json", bad_match)

bad_onchange = copy.deepcopy(main_v1)
bad_onchange["result_bus"]["policy"]["on_policy_change"] = "replay"
write_json("bad-onchange.flow.json", bad_onchange)

bad_two = {
    "version": 1,
    "id": "two-results",
    "title": "two results for one rule",
    "mode": "stream",
    "schemas": copy.deepcopy(base["schemas"]),
    "sources": copy.deepcopy(gate["sources"]),
    "rules": {"r_alert": rule_for({"enabled": True, "reason": "critical-cod"})},
    "results": {
        "a-out": {
            "input": "r_alert",
            "schema": "CodAlert",
            "key": "alertId",
            "store": [{"type": "topic", "name": "bad.a"}],
            "subscriptions": [],
        },
        "b-out": {
            "input": "r_alert",
            "schema": "CodAlert",
            "key": "alertId",
            "store": [{"type": "topic", "name": "bad.b"}],
            "subscriptions": [],
        },
    },
    "execution": {"state": {"topic": "bad-state"}},
    "result_bus": bus(port_main, V1_POLICY),
}
write_json("bad-two-results.flow.json", bad_two)

bad_ledger = copy.deepcopy(main_v1)
bad_ledger["result_bus"]["ledger_topic"] = "cod-alert.alerts"
write_json("bad-ledger-same.flow.json", bad_ledger)

# ---- shared assertion helpers (imported by the check blocks) ----
CHECKLIB = r'''
import datetime
import json
import re

TOPIC_PAT = re.compile(r"^sha1:[0-9a-f]{12}$")


def read_consume(path):
    rows = []
    for line in open(path, encoding="utf-8"):
        if not line.strip():
            continue
        parts = line.rstrip("\n").split("\t", 3)
        assert len(parts) == 4, "consume line is not offset/ts/key/value: %r" % (line[:100],)
        rows.append({"offset": int(parts[0]), "ts": int(parts[1]), "key": parts[2], "value": parts[3]})
    return rows


def values(rows):
    return [r["value"] for r in rows]


def read_jsonl(path):
    return [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]


def read_lines(path):
    try:
        return open(path, encoding="utf-8").read().splitlines()
    except FileNotFoundError:
        return []


def expect_event(ev, *, pipeline, status, rule_id=None, env="prod", tenant="stock",
                 notify=True, notify_reason=None, title="COD 连续超标预警"):
    assert isinstance(ev, dict), ev
    assert ev.get("schema") == "moonflux.result.v1", ev
    eid = ev.get("event_id")
    assert isinstance(eid, str) and eid.startswith("evt-") and len(eid) == 36, ev
    assert ev.get("event_type") == "moonflux.alert.v1", ev
    assert ev.get("env") == env and ev.get("tenant") == tenant, ev
    src = ev.get("source")
    assert isinstance(src, dict), ev
    assert src.get("pipeline") == pipeline, (src, pipeline)
    if rule_id is not None:
        assert src.get("rule_id") == rule_id, src
    for k in ("rule_id", "rule_version", "config_version"):
        assert isinstance(src.get(k), str) and src[k], (k, src)
    assert src["rule_version"].startswith("sha1:"), src
    assert src["config_version"].startswith("sha1:"), src
    assert ev.get("kind") == "alert", ev
    assert ev.get("status") == status, ev
    assert ev.get("severity") == "warning", ev
    assert ev.get("title") == title and ev.get("message") == "", ev
    assert ev.get("labels") == {"market": "cn"}, ev
    assert ev.get("trace_id") == "", ev
    assert ev.get("notify") is notify, ev
    if notify_reason is not None:
        assert ev.get("notify_reason") == notify_reason, ev
    data = ev.get("data")
    assert isinstance(data, dict), ev
    assert data.get("schema") == "moonflux.alert.v1", data
    assert data.get("status") == status and data.get("point") == "CN_in_COD", data
    assert ev.get("alert_id") == data.get("alertId") and isinstance(ev.get("alert_id"), str), ev
    assert ev.get("entity") == {"type": "point", "id": "CN_in_COD"}, ev
    et = ev.get("event_time")
    assert isinstance(et, str) and et.endswith("Z"), et
    seq = ev.get("sequence")
    assert isinstance(seq, (int, float)) and float(seq).is_integer(), ev
    dt = datetime.datetime.fromisoformat(et.replace("Z", "+00:00"))
    assert int(dt.timestamp() * 1000) == int(seq), (et, seq)
    # FlowSpec alerts take event_time/sequence from the business field
    # (lastAt, ISO-8601): the event happened at the last exceedance, not at
    # ingest time; emitted_at is the host wall clock.
    assert et == data.get("lastAt"), (et, data.get("lastAt"))
    em = ev.get("emitted_at")
    assert isinstance(em, str) and em.endswith("Z") and len(em) >= 20, ev
    return ev


def expect_ledger(row, event, *, projected, reason, policy_version, mqtt_topic,
                  pipeline, env="prod", tenant="stock"):
    assert TOPIC_PAT.match(policy_version or ""), policy_version
    rec = json.loads(row["value"])
    assert rec.get("schema") == "moonflux.projection.v1", rec
    assert row["key"] == event["event_id"] == rec.get("event_id"), (row["key"], rec)
    assert rec.get("event_type") == event["event_type"], rec
    assert rec.get("event_time") == event["event_time"], rec
    assert rec.get("env") == env and rec.get("tenant") == tenant, rec
    assert rec.get("pipeline") == pipeline, rec
    assert rec.get("projected") is projected, rec
    assert rec.get("reason") == reason, rec
    assert rec.get("policy_version") == policy_version, rec
    assert rec.get("mqtt_topic") == mqtt_topic, rec
    da = rec.get("decided_at")
    assert isinstance(da, str) and da.endswith("Z") and len(da) >= 20, rec
    return rec


def broker_facts(path):
    return read_lines(path)


def publish_lines(facts, topic=None, qos=1, retain=0):
    out = []
    for line in facts:
        if not line.startswith("publish_detail "):
            continue
        fields = dict(part.split("=", 1) for part in line.split()[1:] if "=" in part)
        if topic is not None and fields.get("topic") != topic:
            continue
        if qos is not None and fields.get("qos") != str(qos):
            continue
        if retain is not None and fields.get("retain") != str(retain):
            continue
        out.append(fields)
    return out
'''
with open(os.path.join(fix, "checklib.py"), "w", encoding="utf-8") as fh:
    fh.write(CHECKLIB)
PY

# ============================================================================
# Leg 1: plan / validation
# ============================================================================
PLAN="$("$EXE" flow plan --file "$FIX/main-v1.flow.json" 2>&1)" || fail "1: flow plan failed: $PLAN"
printf '%s\n' "$PLAN" > "$WORK/plan-main-v1.txt"
printf '%s\n' "$PLAN" | grep -Fq "event       result-event -> env=prod tenant=stock pipeline=cod-alert (moonflux.result.v1)" ||
  fail "1: plan does not show the result-event mapping for cod-alert"
V1="$(plan_check "$WORK/plan-main-v1.txt" cod-alert-p0 "moonflux/v1/results/prod/stock/cod-alert" "cod-alert.alerts.projection")" ||
  fail "1: plan does not show projector cod-alert-p0 with the topic, policy version and ledger topic"
[ -n "$V1" ] || fail "1: could not extract the policy version from the plan"
pass "1a. flow plan: projector cod-alert-p0 -> moonflux/v1/results/prod/stock/cod-alert (policy $V1, ledger cod-alert.alerts.projection)"

bad_plan() { # desc, file, required substrings...
  local desc="$1" file="$2"
  shift 2
  if "$EXE" flow plan --file "$file" > "$WORK/bad-plan.out" 2>&1; then
    fail "1: $desc was accepted at plan time"
  fi
  local pat
  for pat in "$@"; do
    grep -Fq -- "$pat" "$WORK/bad-plan.out" ||
      { cat "$WORK/bad-plan.out" >&2; fail "1: refusal for '$desc' does not mention '$pat'"; }
  done
}
bad_plan "result_bus unknown policy match field" "$FIX/bad-match.flow.json" "mood" "not supported"
bad_plan "unsupported on_policy_change" "$FIX/bad-onchange.flow.json" "on_policy_change" "new-events-only"
bad_plan "result_bus with two results on one rule" "$FIX/bad-two-results.flow.json" "result_bus" "one result output per rule task"
bad_plan "ledger topic equal to result topic" "$FIX/bad-ledger-same.flow.json" "must differ from the result topic"
pass "1b. invalid result_bus configs refused at plan: unknown match field, on_policy_change, two results per rule, ledger==result"

# ============================================================================
# Leg 2: end-to-end + gate + byte identity
# ============================================================================
python3 "$ROOT/scripts/mqtt_test_broker.py" --listen "127.0.0.1:$PORT_MAIN" --route \
  --facts "$WORK/main-broker.facts" --received "$WORK/main-broker.received" \
  > "$WORK/main-broker.log" 2>&1 </dev/null &
MAIN_BROKER_PID=$!
wait_until "main broker listening" 80 grep -Fq "mqtt test broker listening" "$WORK/main-broker.log" ||
  { cat "$WORK/main-broker.log" >&2; fail "2: main broker did not start"; }

python3 "$ROOT/scripts/mqtt_result_consumer.py" --listen "127.0.0.1:$PORT_MAIN" \
  --topic "moonflux/v1/results/prod/#" \
  --out "$WORK/main-consumer.ndjson" --facts "$WORK/main-consumer.facts.json" \
  --seen "$WORK/main-consumer.seen" --ready-file "$WORK/main-consumer.ready" \
  --max-events 2 --duration 30000 > "$WORK/main-consumer.out" 2> "$WORK/main-consumer.err" </dev/null &
MAIN_CONSUMER_PID=$!
wait_until "consumer ready" 80 test -f "$WORK/main-consumer.ready" ||
  { cat "$WORK/main-consumer.err" >&2; fail "2: consumer did not subscribe"; }

"$EXE" flow apply --file "$FIX/main-v1.flow.json" --data-dir "$DATA_MAIN" > "$WORK/apply-main.out" 2>&1 ||
  { cat "$WORK/apply-main.out" >&2; fail "2: flow apply failed"; }
grep -Fq "applied flow cod-alert" "$WORK/apply-main.out" || fail "2: apply output does not name the flow"
grep -Fq "1 projection task(s)" "$WORK/apply-main.out" ||
  { cat "$WORK/apply-main.out" >&2; fail "2: apply output does not report one projection task"; }
python3 - "$DATA_MAIN/flows/cod-alert.json" "$DATA_MAIN" <<'PY' || fail "2: flow record / task set do not carry the projection task"
import json
import sys

record = json.load(open(sys.argv[1], encoding="utf-8"))
assert record.get("projections") == ["cod-alert-p0"], record
assert record.get("computes") == ["cod-alert"], record
PY
"$EXE" pipeline list --data-dir "$DATA_MAIN" > "$WORK/main-tasks.txt" 2>&1 ||
  { cat "$WORK/main-tasks.txt" >&2; fail "2: pipeline list failed after apply"; }
grep -Fq "cod-alert-p0" "$WORK/main-tasks.txt" ||
  { cat "$WORK/main-tasks.txt" >&2; fail "2: task set does not list projector cod-alert-p0"; }
grep -Fq "cod-alert" "$WORK/main-tasks.txt" || fail "2: task set does not list compute cod-alert"
pass "2a. apply: flow record has projections=[cod-alert-p0]; task set lists compute + projector"

main_done() {
  [ "$(result_count cod-alert.alerts "$DATA_MAIN")" = "2" ] &&
    [ "$(received_lines "$WORK/main-broker.received")" = "2" ] &&
    [ "$(json_num "$WORK/main-consumer.facts.json" accepted)" = "2" ]
}
"$EXE" flow run --name cod-alert --data-dir "$DATA_MAIN" --cli "$EXE" \
  > "$WORK/flow-main.out" 2> "$WORK/flow-main.err" </dev/null &
FLOW_PID=$!
wait_until "main flow: 2 results, 2 MQTT publishes, 2 consumer accepts" 300 main_done ||
  fail "2: flow run did not deliver FIRING + RESOLVED end-to-end"
if ! wait_pid "$MAIN_CONSUMER_PID" 100; then
  fail "2: consumer did not exit after --max-events 2"
fi
[ "$WAIT_RC" = "0" ] || fail "2: consumer exited with $WAIT_RC"
MAIN_CONSUMER_PID=""
stop_flow
reap_data "$DATA_MAIN"

"$EXE" consume --topic cod-alert.alerts --from 0 --data-dir "$DATA_MAIN" > "$WORK/main-result-2.out" 2> "$WORK/main-result-2.err" ||
  { cat "$WORK/main-result-2.err" >&2; fail "2: consume result log failed"; }
"$EXE" consume --topic cod-alert.alerts.projection --from 0 --data-dir "$DATA_MAIN" > "$WORK/main-ledger-2.out" 2> "$WORK/main-ledger-2.err" ||
  { cat "$WORK/main-ledger-2.err" >&2; fail "2: consume ledger topic failed"; }
if ! python3 - "$FIX" "$WORK" "$V1" <<'PY' > "$WORK/check-leg2.out" 2>&1
import json
import sys

fix, work, v1 = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, fix)
import checklib as c

topic = "moonflux/v1/results/prod/stock/cod-alert"
result_rows = c.read_consume(work + "/main-result-2.out")
ledger_rows = c.read_consume(work + "/main-ledger-2.out")
assert len(result_rows) == 2, "result log should hold exactly 2 events, got %d" % len(result_rows)
assert len(ledger_rows) == 2, "ledger should hold 2 records, got %d" % len(ledger_rows)
values = c.values(result_rows)

# Result Event v1 in the result log, in order: FIRING then RESOLVED.
firing = json.loads(values[0])
resolved = json.loads(values[1])
c.expect_event(firing, pipeline="cod-alert", rule_id="cod_run", status="FIRING", notify_reason="critical-cod")
c.expect_event(resolved, pipeline="cod-alert", rule_id="cod_run", status="RESOLVED", notify_reason="critical-cod")
assert firing["event_time"] == "2026-12-27T15:00:00.000Z", firing["event_time"]
assert resolved["event_time"] == "2026-12-27T15:00:00.000Z", resolved["event_time"]
assert firing["sequence"] == 1798383600000 and resolved["sequence"] == 1798383600000, (firing["sequence"], resolved["sequence"])
assert firing["alert_id"] == resolved["alert_id"] == "CN_in_COD:1798358400000", (firing["alert_id"], resolved["alert_id"])
assert firing["data"]["type"] == "COD_CONSECUTIVE_EXCEED", firing["data"]
assert firing["data"]["value"] == 342 and firing["data"]["count"] == 8 and firing["data"]["threshold"] == 300, firing["data"]
assert firing["data"]["firstAt"] == "2026-12-27T08:00:00.000Z" and firing["data"]["lastAt"] == "2026-12-27T15:00:00.000Z", firing["data"]
assert resolved["data"]["type"] == "COD_RECOVERED", resolved["data"]
assert resolved["data"]["value"] == 290 and resolved["data"]["count"] == 8 and resolved["data"]["threshold"] == 300, resolved["data"]
assert firing["event_id"] != resolved["event_id"]

# Publisher-side wire facts: exact topic, QoS 1, retain 0, exactly 2 publishes.
received = c.read_lines(work + "/main-broker.received")
assert len(received) == 2, "broker received %d payloads" % len(received)
facts = c.broker_facts(work + "/main-broker.facts")
pubs = c.publish_lines(facts, topic=topic, qos=1, retain=0)
assert len(pubs) == 2, "expected 2 publish_detail on %s qos=1 retain=0, got %r" % (topic, pubs)
assert c.publish_lines(facts, qos=None, retain=None) and len(c.publish_lines(facts, qos=None, retain=None)) == 2, facts
assert len([l for l in facts if l.startswith("publish topic=" + topic)]) == 2, facts
assert not c.publish_lines(facts, topic=None, qos=0, retain=None), "no QoS 0 publish expected"
assert not c.publish_lines(facts, topic=None, qos=None, retain=1), "no retained publish expected"
routes = [l for l in facts if l.startswith("route ")]
assert len(routes) == 2 and all("filter=moonflux/v1/results/prod/#" in l and "subscriber=moonflux-result-consumer" in l for l in routes), routes
assert len([l for l in facts if l.startswith("puback ")]) == 2, "consumer should PUBACK both routed QoS1 messages: %r" % facts

# Byte identity: result log value == broker-received payload == consumer raw.
assert values == received, "result log values and MQTT payloads differ:\n%r\n%r" % (values, received)
consumer_lines = c.read_jsonl(work + "/main-consumer.ndjson")
assert len(consumer_lines) == 2, consumer_lines
assert all(not line["duplicate"] and not line["malformed"] and line["topic"] == topic for line in consumer_lines), consumer_lines
assert [line["raw"] for line in consumer_lines] == values, "consumer raw payloads are not byte-identical to the result log"
assert [line["event_id"] for line in consumer_lines] == [firing["event_id"], resolved["event_id"]]
assert all(line["qos"] == 1 and line["retain"] == 0 for line in consumer_lines), consumer_lines
cf = json.load(open(work + "/main-consumer.facts.json", encoding="utf-8"))
assert cf["messages"] == 2 and cf["accepted"] == 2 and cf["duplicates"] == 0 and cf["malformed"] == 0, cf
assert cf["qos"] == {"0": 0, "1": 2} and cf["retain"] == {"0": 2, "1": 0}, cf
assert cf["topics"] == {topic: 2}, cf

# Ledger: one moonflux.projection.v1 record per valid event.
for row, ev in zip(ledger_rows, (firing, resolved)):
    c.expect_ledger(row, ev, projected=True, reason="include:alerts", policy_version=v1,
                    mqtt_topic=topic, pipeline="cod-alert")

# keep prefixes for the later legs
with open(work + "/main-result-2.txt", "w", encoding="utf-8") as fh:
    fh.write("\n".join(values) + "\n")
with open(work + "/main-ledger-2.txt", "w", encoding="utf-8") as fh:
    fh.write("\n".join(c.values(ledger_rows)) + "\n")
with open(work + "/main-received-2.txt", "w", encoding="utf-8") as fh:
    fh.write("\n".join(received) + "\n")
PY
then
  cat "$WORK/check-leg2.out" >&2
  fail "2: end-to-end assertions failed"
fi
pass "2b. FIRING+RESOLVED on moonflux/v1/results/prod/stock/cod-alert qos=1 retain=0; payloads byte-identical to the result log"
pass "2c. local mqtt_result_consumer.py received, PUBACKed and accepted both events; ledger has 2 records with policy $V1"

# ============================================================================
# Leg 3: gate configurable — include/exclude/default/notify=false/env=backtest
# ============================================================================
python3 "$ROOT/scripts/mqtt_test_broker.py" --listen "127.0.0.1:$PORT_GATE" --route \
  --facts "$WORK/gate-broker.facts" --received "$WORK/gate-broker.received" \
  > "$WORK/gate-broker.log" 2>&1 </dev/null &
GATE_BROKER_PID=$!
wait_until "gate broker listening" 80 grep -Fq "mqtt test broker listening" "$WORK/gate-broker.log" ||
  { cat "$WORK/gate-broker.log" >&2; fail "3: gate broker did not start"; }

# ---- 3a. multi-rule flow: r_alert (notify true) + r_quiet (notify false) ----
PLAN_GATE="$("$EXE" flow plan --file "$FIX/gate.flow.json" 2>&1)" || fail "3: gate flow plan failed: $PLAN_GATE"
printf '%s\n' "$PLAN_GATE" > "$WORK/plan-gate.txt"
VG="$(plan_check "$WORK/plan-gate.txt" gate-p0 "moonflux/v1/results/prod/stock/gate-r0" "gate.alerts.projection")" ||
  fail "3: gate plan does not show projector gate-p0 -> gate-r0 (default ledger)"
VG1="$(plan_check "$WORK/plan-gate.txt" gate-p1 "moonflux/v1/results/prod/stock/gate-r1" "gate.quiet.projection")" ||
  fail "3: gate plan does not show projector gate-p1 -> gate-r1 (default ledger)"
[ "$VG" = "$VG1" ] || fail "3: both projectors of one flow must share one policy version ($VG vs $VG1)"
pass "3a-plan. multi-rule plan: gate-p0 -> .../gate-r0 (ledger gate.alerts.projection), gate-p1 -> .../gate-r1 (ledger gate.quiet.projection)"

"$EXE" flow apply --file "$FIX/gate.flow.json" --data-dir "$DATA_GATE" > "$WORK/apply-gate.out" 2>&1 ||
  { cat "$WORK/apply-gate.out" >&2; fail "3: gate flow apply failed"; }
grep -Fq "2 projection task(s)" "$WORK/apply-gate.out" || { cat "$WORK/apply-gate.out" >&2; fail "3: gate apply should create 2 projection tasks"; }
python3 - "$DATA_GATE/flows/gate.json" <<'PY' || fail "3: gate flow record projections are wrong"
import json
import sys

record = json.load(open(sys.argv[1], encoding="utf-8"))
assert record.get("projections") == ["gate-p0", "gate-p1"], record
assert record.get("computes") == ["gate-r0", "gate-r1"], record
PY
gate_done() {
  [ "$(result_count gate.alerts "$DATA_GATE")" = "2" ] &&
    [ "$(result_count gate.quiet "$DATA_GATE")" = "2" ] &&
    [ "$(result_count gate.alerts.projection "$DATA_GATE")" = "2" ] &&
    [ "$(result_count gate.quiet.projection "$DATA_GATE")" = "2" ] &&
    [ "$(received_lines "$WORK/gate-broker.received")" = "1" ]
}
"$EXE" flow run --name gate --data-dir "$DATA_GATE" --cli "$EXE" \
  > "$WORK/flow-gate.out" 2> "$WORK/flow-gate.err" </dev/null &
FLOW_PID=$!
wait_until "gate multi-rule flow: 2+2 results, 2+2 ledger records, 1 MQTT publish" 300 gate_done ||
  fail "3: gate multi-rule flow did not reach the expected state"
stop_flow
reap_data "$DATA_GATE"

for t in gate.alerts gate.quiet gate.alerts.projection gate.quiet.projection; do
  "$EXE" consume --topic "$t" --from 0 --data-dir "$DATA_GATE" > "$WORK/leg3-$t.out" 2> "$WORK/leg3-$t.err" ||
    { cat "$WORK/leg3-$t.err" >&2; fail "3: consume $t failed"; }
done
if ! python3 - "$FIX" "$WORK" "$VG" <<'PY' > "$WORK/check-leg3a.out" 2>&1
import json
import sys

fix, work, vg = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, fix)
import checklib as c

alert_values = c.values(c.read_consume(work + "/leg3-gate.alerts.out"))
quiet_values = c.values(c.read_consume(work + "/leg3-gate.quiet.out"))
assert len(alert_values) == 2 and len(quiet_values) == 2, (len(alert_values), len(quiet_values))
a_fire, a_res = json.loads(alert_values[0]), json.loads(alert_values[1])
q_fire, q_res = json.loads(quiet_values[0]), json.loads(quiet_values[1])
c.expect_event(a_fire, pipeline="gate-r0", rule_id="r_alert", status="FIRING", notify_reason="critical-cod")
c.expect_event(a_res, pipeline="gate-r0", rule_id="r_alert", status="RESOLVED", notify_reason="critical-cod")
c.expect_event(q_fire, pipeline="gate-r1", rule_id="r_quiet", status="FIRING", notify=False, notify_reason="informational")
c.expect_event(q_res, pipeline="gate-r1", rule_id="r_quiet", status="RESOLVED", notify=False, notify_reason="informational")
assert a_fire["event_id"] != q_fire["event_id"]

# Result logs retain everything (2 + 2); MQTT got exactly one event: the FIRING.
received = c.read_lines(work + "/gate-broker.received")
assert received == [alert_values[0]], "MQTT should carry only the included FIRING: %r" % received
facts = c.broker_facts(work + "/gate-broker.facts")
topic0 = "moonflux/v1/results/prod/stock/gate-r0"
topic1 = "moonflux/v1/results/prod/stock/gate-r1"
assert len(c.publish_lines(facts, topic=topic0, qos=1, retain=0)) == 1, facts
assert c.publish_lines(facts, topic=topic1, qos=None, retain=None) == [], "notify=false rule must not publish: %r" % facts
assert len([l for l in facts if l.startswith("publish topic=" + topic1)]) == 0, facts

# Ledger: include/exclude/notify-false reasons, default ledger topic.
l_alert = c.read_consume(work + "/leg3-gate.alerts.projection.out")
l_quiet = c.read_consume(work + "/leg3-gate.quiet.projection.out")
assert len(l_alert) == 2 and len(l_quiet) == 2, (len(l_alert), len(l_quiet))
c.expect_ledger(l_alert[0], a_fire, projected=True, reason="include:firing", policy_version=vg, mqtt_topic=topic0, pipeline="gate-r0")
c.expect_ledger(l_alert[1], a_res, projected=False, reason="exclude:no-resolved", policy_version=vg, mqtt_topic=topic0, pipeline="gate-r0")
c.expect_ledger(l_quiet[0], q_fire, projected=False, reason="event:notify-false", policy_version=vg, mqtt_topic=topic1, pipeline="gate-r1")
c.expect_ledger(l_quiet[1], q_res, projected=False, reason="event:notify-false", policy_version=vg, mqtt_topic=topic1, pipeline="gate-r1")
PY
then
  cat "$WORK/check-leg3a.out" >&2
  fail "3: multi-rule gate assertions failed"
fi
pass "3a. r_alert FIRING included; RESOLVED exclude:no-resolved; r_quiet notify=false -> event:notify-false (retained in log, not on MQTT)"

# ---- 3b. default:false + include only FIRING ----
PLAN_GD="$("$EXE" flow plan --file "$FIX/gate-default.flow.json" 2>&1)" || fail "3: gate-default plan failed: $PLAN_GD"
printf '%s\n' "$PLAN_GD" > "$WORK/plan-gate-default.txt"
VGD="$(plan_check "$WORK/plan-gate-default.txt" gate-default-p0 "moonflux/v1/results/prod/stock/gate-default" "gate-default.alerts.projection")" ||
  fail "3: gate-default plan does not show its projector/default ledger"
"$EXE" flow apply --file "$FIX/gate-default.flow.json" --data-dir "$DATA_GATE_DEFAULT" > "$WORK/apply-gate-default.out" 2>&1 ||
  { cat "$WORK/apply-gate-default.out" >&2; fail "3: gate-default apply failed"; }
grep -Fq "1 projection task(s)" "$WORK/apply-gate-default.out" || fail "3: gate-default apply should create 1 projection task"
gate_default_done() {
  [ "$(result_count gate-default.alerts "$DATA_GATE_DEFAULT")" = "2" ] &&
    [ "$(result_count gate-default.alerts.projection "$DATA_GATE_DEFAULT")" = "2" ] &&
    [ "$(received_lines "$WORK/gate-broker.received")" = "2" ]
}
"$EXE" flow run --name gate-default --data-dir "$DATA_GATE_DEFAULT" --cli "$EXE" \
  > "$WORK/flow-gate-default.out" 2> "$WORK/flow-gate-default.err" </dev/null &
FLOW_PID=$!
wait_until "gate-default flow: 2 results, 2 ledger records, 2 total MQTT publishes" 300 gate_default_done ||
  fail "3: gate-default flow did not reach the expected state"
stop_flow
reap_data "$DATA_GATE_DEFAULT"

for t in gate-default.alerts gate-default.alerts.projection; do
  "$EXE" consume --topic "$t" --from 0 --data-dir "$DATA_GATE_DEFAULT" > "$WORK/leg3-$t.out" 2> "$WORK/leg3-$t.err" ||
    { cat "$WORK/leg3-$t.err" >&2; fail "3: consume $t failed"; }
done
if ! python3 - "$FIX" "$WORK" "$VGD" <<'PY' > "$WORK/check-leg3b.out" 2>&1
import json
import sys

fix, work, vgd = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, fix)
import checklib as c

topic = "moonflux/v1/results/prod/stock/gate-default"
values = c.values(c.read_consume(work + "/leg3-gate-default.alerts.out"))
assert len(values) == 2, values
fire, res = json.loads(values[0]), json.loads(values[1])
c.expect_event(fire, pipeline="gate-default", rule_id="cod_run", status="FIRING", notify_reason="critical-cod")
c.expect_event(res, pipeline="gate-default", rule_id="cod_run", status="RESOLVED", notify_reason="critical-cod")

received = c.read_lines(work + "/gate-broker.received")
assert len(received) == 2, received
assert received[0] == c.values(c.read_consume(work + "/leg3-gate.alerts.out"))[0], "first payload should be gate r_alert FIRING from 3a"
assert received[1] == values[0], "default:false flow should publish only its included FIRING"
facts = c.broker_facts(work + "/gate-broker.facts")
assert len(c.publish_lines(facts, topic=topic, qos=1, retain=0)) == 1, facts
assert len([l for l in facts if l.startswith("publish topic=" + topic)]) == 1, facts

ledger = c.read_consume(work + "/leg3-gate-default.alerts.projection.out")
assert len(ledger) == 2, ledger
c.expect_ledger(ledger[0], fire, projected=True, reason="include:firing", policy_version=vgd, mqtt_topic=topic, pipeline="gate-default")
c.expect_ledger(ledger[1], res, projected=False, reason="default-false", policy_version=vgd, mqtt_topic=topic, pipeline="gate-default")
PY
then
  cat "$WORK/check-leg3b.out" >&2
  fail "3: default:false gate assertions failed"
fi
pass "3b. include FIRING only: FIRING published; RESOLVED retained in log with default-false (default ledger topic works)"

# ---- 3c. env=backtest refuses projection even when included ----
PLAN_GB="$("$EXE" flow plan --file "$FIX/gate-backtest.flow.json" 2>&1)" || fail "3: gate-backtest plan failed: $PLAN_GB"
printf '%s\n' "$PLAN_GB" > "$WORK/plan-gate-backtest.txt"
VGB="$(plan_check "$WORK/plan-gate-backtest.txt" gate-backtest-p0 "moonflux/v1/results/backtest/stock/gate-backtest" "gate-backtest.alerts.projection")" ||
  fail "3: gate-backtest plan does not show its backtest topic/projector"
"$EXE" flow apply --file "$FIX/gate-backtest.flow.json" --data-dir "$DATA_GATE_BACKTEST" > "$WORK/apply-gate-backtest.out" 2>&1 ||
  { cat "$WORK/apply-gate-backtest.out" >&2; fail "3: gate-backtest apply failed"; }
grep -Fq "1 projection task(s)" "$WORK/apply-gate-backtest.out" || fail "3: gate-backtest apply should create 1 projection task"
gate_backtest_done() {
  [ "$(result_count gate-backtest.alerts "$DATA_GATE_BACKTEST")" = "2" ] &&
    [ "$(result_count gate-backtest.alerts.projection "$DATA_GATE_BACKTEST")" = "2" ]
}
"$EXE" flow run --name gate-backtest --data-dir "$DATA_GATE_BACKTEST" --cli "$EXE" \
  > "$WORK/flow-gate-backtest.out" 2> "$WORK/flow-gate-backtest.err" </dev/null &
FLOW_PID=$!
wait_until "gate-backtest flow: 2 results, 2 ledger records" 300 gate_backtest_done ||
  fail "3: gate-backtest flow did not reach the expected state"
stop_flow
reap_data "$DATA_GATE_BACKTEST"

for t in gate-backtest.alerts gate-backtest.alerts.projection; do
  "$EXE" consume --topic "$t" --from 0 --data-dir "$DATA_GATE_BACKTEST" > "$WORK/leg3-$t.out" 2> "$WORK/leg3-$t.err" ||
    { cat "$WORK/leg3-$t.err" >&2; fail "3: consume $t failed"; }
done
if ! python3 - "$FIX" "$WORK" "$VGB" <<'PY' > "$WORK/check-leg3c.out" 2>&1
import json
import sys

fix, work, vgb = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, fix)
import checklib as c

topic = "moonflux/v1/results/backtest/stock/gate-backtest"
values = c.values(c.read_consume(work + "/leg3-gate-backtest.alerts.out"))
assert len(values) == 2, values
fire, res = json.loads(values[0]), json.loads(values[1])
c.expect_event(fire, pipeline="gate-backtest", rule_id="cod_run", status="FIRING", env="backtest", notify_reason="critical-cod")
c.expect_event(res, pipeline="gate-backtest", rule_id="cod_run", status="RESOLVED", env="backtest", notify_reason="critical-cod")

assert len(c.read_lines(work + "/gate-broker.received")) == 2, "backtest must add no MQTT payload"
facts = c.broker_facts(work + "/gate-broker.facts")
assert c.publish_lines(facts, topic=topic, qos=None, retain=None) == [], "backtest topic must never be published: %r" % facts
assert not [l for l in facts if "moonflux/v1/results/backtest/" in l], facts

ledger = c.read_consume(work + "/leg3-gate-backtest.alerts.projection.out")
assert len(ledger) == 2, ledger
c.expect_ledger(ledger[0], fire, projected=False, reason="env:backtest", policy_version=vgb, mqtt_topic=topic, pipeline="gate-backtest", env="backtest")
c.expect_ledger(ledger[1], res, projected=False, reason="env:backtest", policy_version=vgb, mqtt_topic=topic, pipeline="gate-backtest", env="backtest")
PY
then
  cat "$WORK/check-leg3c.out" >&2
  fail "3: env=backtest gate assertions failed"
fi
pass "3c. env=backtest: both events retained in the result log, ledger env:backtest, MQTT gets nothing even though included"

stop_pid "${GATE_BROKER_PID:-}"
GATE_BROKER_PID=""

# ============================================================================
# Leg 4: ledger + policy version + new-events-only
# ============================================================================
# Re-applying the same policy keeps policy_version stable.
"$EXE" flow apply --file "$FIX/main-v1.flow.json" --data-dir "$DATA_MAIN" > "$WORK/apply-main-replay.out" 2>&1 ||
  { cat "$WORK/apply-main-replay.out" >&2; fail "4: re-applying the same flow failed"; }
PLAN_V1B="$("$EXE" flow plan --file "$FIX/main-v1.flow.json" 2>&1)" || fail "4: plan after same-policy re-apply failed"
printf '%s\n' "$PLAN_V1B" > "$WORK/plan-main-v1b.txt"
V1B="$(plan_check "$WORK/plan-main-v1b.txt" cod-alert-p0 "moonflux/v1/results/prod/stock/cod-alert" "cod-alert.alerts.projection")" ||
  fail "4: plan after same-policy re-apply lost the projection line"
[ "$V1B" = "$V1" ] || fail "4: policy_version changed on a same-policy re-apply ($V1 -> $V1B)"
[ "$(result_count cod-alert.alerts.projection "$DATA_MAIN")" = "2" ] || fail "4: same-policy re-apply changed the ledger"

# Apply the changed policy (include only RESOLVED) and point the source at cycle 2.
"$EXE" flow apply --file "$FIX/main-v2.flow.json" --data-dir "$DATA_MAIN" > "$WORK/apply-main-v2.out" 2>&1 ||
  { cat "$WORK/apply-main-v2.out" >&2; fail "4: applying the changed policy failed"; }
grep -Fq "1 projection task(s)" "$WORK/apply-main-v2.out" || fail "4: changed-policy apply should still create 1 projection task"
PLAN_V2="$("$EXE" flow plan --file "$FIX/main-v2.flow.json" 2>&1)" || fail "4: plan for changed policy failed"
printf '%s\n' "$PLAN_V2" > "$WORK/plan-main-v2.txt"
V2="$(plan_check "$WORK/plan-main-v2.txt" cod-alert-p0 "moonflux/v1/results/prod/stock/cod-alert" "cod-alert.alerts.projection")" ||
  fail "4: plan for changed policy lost the projection line"
[ -n "$V2" ] && [ "$V2" != "$V1" ] || fail "4: policy_version did not change when the policy changed ($V1 -> $V2)"
pass "4a. policy_version stable across same-policy re-apply ($V1), changes on policy change ($V2); ledger old records untouched"

# Restart the consumer with the persisted seen set: it must see only the new event.
python3 "$ROOT/scripts/mqtt_result_consumer.py" --listen "127.0.0.1:$PORT_MAIN" \
  --topic "moonflux/v1/results/prod/#" \
  --out "$WORK/main-consumer2.ndjson" --facts "$WORK/main-consumer2.facts.json" \
  --seen "$WORK/main-consumer.seen" --ready-file "$WORK/main-consumer2.ready" \
  --max-events 1 --duration 30000 > "$WORK/main-consumer2.out" 2> "$WORK/main-consumer2.err" </dev/null &
MAIN_CONSUMER_PID=$!
wait_until "consumer2 ready" 80 test -f "$WORK/main-consumer2.ready" ||
  { cat "$WORK/main-consumer2.err" >&2; fail "4: consumer2 did not subscribe"; }

main_v2_done() {
  [ "$(result_count cod-alert.alerts "$DATA_MAIN")" = "4" ] &&
    [ "$(received_lines "$WORK/main-broker.received")" = "3" ] &&
    [ "$(result_count cod-alert.alerts.projection "$DATA_MAIN")" = "4" ] &&
    [ "$(json_num "$WORK/main-consumer2.facts.json" accepted)" = "1" ]
}
"$EXE" flow run --name cod-alert --data-dir "$DATA_MAIN" --cli "$EXE" \
  > "$WORK/flow-main-v2.out" 2> "$WORK/flow-main.err" </dev/null &
FLOW_PID=$!
wait_until "policy change flow: 4 results, 3 MQTT publishes, 4 ledger records, 1 new consumer accept" 300 main_v2_done ||
  fail "4: changed-policy run did not reach the expected state"
if ! wait_pid "$MAIN_CONSUMER_PID" 100; then fail "4: consumer2 did not exit after --max-events 1"; fi
[ "$WAIT_RC" = "0" ] || fail "4: consumer2 exited with $WAIT_RC"
MAIN_CONSUMER_PID=""
stop_flow
reap_data "$DATA_MAIN"

"$EXE" consume --topic cod-alert.alerts --from 0 --data-dir "$DATA_MAIN" > "$WORK/main-result-4.out" 2> "$WORK/main-result-4.err" ||
  { cat "$WORK/main-result-4.err" >&2; fail "4: consume result log failed"; }
"$EXE" consume --topic cod-alert.alerts.projection --from 0 --data-dir "$DATA_MAIN" > "$WORK/main-ledger-4.out" 2> "$WORK/main-ledger-4.err" ||
  { cat "$WORK/main-ledger-4.err" >&2; fail "4: consume ledger failed"; }
if ! python3 - "$FIX" "$WORK" "$V1" "$V2" <<'PY' > "$WORK/check-leg4.out" 2>&1
import json
import sys

fix, work, v1, v2 = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
sys.path.insert(0, fix)
import checklib as c

topic = "moonflux/v1/results/prod/stock/cod-alert"
result_rows = c.read_consume(work + "/main-result-4.out")
ledger_rows = c.read_consume(work + "/main-ledger-4.out")
assert len(result_rows) == 4, len(result_rows)
assert len(ledger_rows) == 4, len(ledger_rows)
values = c.values(result_rows)
old_values = c.read_lines(work + "/main-result-2.txt")
old_ledger = c.read_lines(work + "/main-ledger-2.txt")
old_received = c.read_lines(work + "/main-received-2.txt")

# Old result records are untouched; two new events arrived from cycle 2.
assert values[:2] == old_values, "old result records were rewritten"
f2, r2 = json.loads(values[2]), json.loads(values[3])
c.expect_event(f2, pipeline="cod-alert", rule_id="cod_run", status="FIRING", notify_reason="critical-cod")
c.expect_event(r2, pipeline="cod-alert", rule_id="cod_run", status="RESOLVED", notify_reason="critical-cod")
assert f2["data"]["value"] == 327 and f2["data"]["count"] == 8 and r2["data"]["value"] == 290, (f2["data"], r2["data"])
assert f2["event_time"] == r2["event_time"] == "2026-12-28T02:00:00.000Z", (f2["event_time"], r2["event_time"])
assert f2["sequence"] == r2["sequence"] == 1798423200000, (f2["sequence"], r2["sequence"])
assert f2["data"]["firstAt"] == "2026-12-27T19:00:00.000Z" and f2["data"]["lastAt"] == "2026-12-28T02:00:00.000Z", f2["data"]
assert f2["alert_id"] == r2["alert_id"] and f2["alert_id"] != json.loads(values[0])["alert_id"], f2["alert_id"]
assert f2["event_id"] not in [json.loads(v)["event_id"] for v in old_values]

# MQTT grew only by the newly matching RESOLVED; old payloads were not re-published.
received = c.read_lines(work + "/main-broker.received")
assert len(received) == 3, len(received)
assert received[:2] == old_received, "old MQTT payloads changed"
assert received[2] == values[3], "the newly matching event is not the new RESOLVED payload"
assert values[2] not in received, "the new FIRING must not be published under the changed policy"
facts = c.broker_facts(work + "/main-broker.facts")
pubs = c.publish_lines(facts, topic=topic, qos=1, retain=0)
assert len(pubs) == 3, pubs
assert len(c.publish_lines(facts, qos=None, retain=None)) == 3, "old events were re-published"

# Consumer2 used the persisted seen set: exactly one new unique event, zero duplicates.
consumer2 = c.read_jsonl(work + "/main-consumer2.ndjson")
assert len(consumer2) == 1, consumer2
assert consumer2[0]["duplicate"] is False and consumer2[0]["malformed"] is False, consumer2
assert consumer2[0]["event_id"] == r2["event_id"] and consumer2[0]["raw"] == values[3] and consumer2[0]["topic"] == topic, consumer2
cf2 = json.load(open(work + "/main-consumer2.facts.json", encoding="utf-8"))
assert cf2["messages"] == 1 and cf2["accepted"] == 1 and cf2["duplicates"] == 0 and cf2["malformed"] == 0, cf2
seen = [l.strip() for l in open(work + "/main-consumer.seen", encoding="utf-8") if l.strip()]
assert len(seen) == 3, seen

# Ledger: old records byte-identical with the old policy_version; new records use v2.
new_ledger = c.values(ledger_rows)
assert new_ledger[:2] == old_ledger, "old ledger records were re-evaluated/rewritten"
c.expect_ledger(ledger_rows[2], f2, projected=False, reason="default-false", policy_version=v2, mqtt_topic=topic, pipeline="cod-alert")
c.expect_ledger(ledger_rows[3], r2, projected=True, reason="include:resolved-only", policy_version=v2, mqtt_topic=topic, pipeline="cod-alert")
assert json.loads(old_ledger[0])["policy_version"] == v1 and json.loads(old_ledger[1])["policy_version"] == v1, old_ledger

with open(work + "/main-result-4.txt", "w", encoding="utf-8") as fh:
    fh.write("\n".join(values) + "\n")
with open(work + "/main-ledger-4.txt", "w", encoding="utf-8") as fh:
    fh.write("\n".join(new_ledger) + "\n")
with open(work + "/main-received-3.txt", "w", encoding="utf-8") as fh:
    fh.write("\n".join(received) + "\n")
PY
then
  cat "$WORK/check-leg4.out" >&2
  fail "4: policy-change assertions failed"
fi
pass "4b. new cycle only: new FIRING default-false, new RESOLVED include:resolved-only; old ledger/MQTT records unchanged with policy $V1"
pass "4c. restarted consumer (persisted seen set) accepted only the new event; no duplicates, old events not republished"

# ============================================================================
# Leg 5: restart / at-least-once recovery
# ============================================================================
# 5a. Restart flow run with unchanged history: compute replays cycle 2
# (late=drop) and the projector resumes its cursor; nothing is re-published.
"$EXE" flow run --name cod-alert --data-dir "$DATA_MAIN" --cli "$EXE" \
  > "$WORK/flow-restart.out" 2> "$WORK/flow-restart.err" </dev/null &
FLOW_PID=$!
for _ in $(seq 1 15); do
  kill -0 "$FLOW_PID" 2>/dev/null ||
    { cat "$WORK/flow-restart.err" >&2; fail "5: flow run exited on the duplicate-free restart"; }
  [ "$(result_count cod-alert.alerts "$DATA_MAIN")" = "4" ] || fail "5: restart produced new result events"
  [ "$(received_lines "$WORK/main-broker.received")" = "3" ] || fail "5: restart re-published an MQTT event"
  [ "$(result_count cod-alert.alerts.projection "$DATA_MAIN")" = "4" ] || fail "5: restart appended ledger records"
  [ "$(publish_details "$WORK/main-broker.facts")" = "3" ] || fail "5: broker saw a duplicate publish_detail on restart"
  sleep 0.1
done
stop_flow
reap_data "$DATA_MAIN"
pass "5a. restart with --resume: supervisor stayed up, compute replay was dropped, no duplicate MQTT publish/ledger record"

# 5b. Broker offline: stop it, let cycle 3 accumulate, then bring the broker
# back; the projector must retry without advancing its cursor/ledger and then
# deliver exactly the newly matching event.
stop_pid "${MAIN_BROKER_PID:-}"
MAIN_BROKER_PID=""
port_listen "$PORT_MAIN" && fail "5: main broker still listening after stop"

"$EXE" flow apply --file "$FIX/main-v3.flow.json" --data-dir "$DATA_MAIN" > "$WORK/apply-main-v3.out" 2>&1 ||
  { cat "$WORK/apply-main-v3.out" >&2; fail "5: applying cycle 3 failed"; }
PLAN_V3="$("$EXE" flow plan --file "$FIX/main-v3.flow.json" 2>&1)" || fail "5: plan for cycle 3 failed"
printf '%s\n' "$PLAN_V3" > "$WORK/plan-main-v3.txt"
V3="$(plan_check "$WORK/plan-main-v3.txt" cod-alert-p0 "moonflux/v1/results/prod/stock/cod-alert" "cod-alert.alerts.projection")" ||
  fail "5: plan for cycle 3 lost the projection line"
[ "$V3" = "$V2" ] || fail "5: policy_version changed when only the source changed ($V2 -> $V3)"

"$EXE" flow run --name cod-alert --data-dir "$DATA_MAIN" --cli "$EXE" \
  > "$WORK/flow-offline.out" 2> "$WORK/flow-offline.err" </dev/null &
FLOW_PID=$!
offline_accumulated() { [ "$(result_count cod-alert.alerts "$DATA_MAIN")" = "6" ]; }
wait_until "cycle 3 result log (broker offline)" 300 offline_accumulated ||
  fail "5: compute did not write cycle 3 results while the broker was down"
offline_retrying() {
  grep -Eq "retrying|mqtt publish|connect" "$DATA_MAIN/logs/cod-alert-p0.stderr" 2>/dev/null
}
wait_until "projector retry log with broker offline" 150 offline_retrying ||
  fail "5: projector did not attempt/retry publishing while the broker was offline"
# The failed batch must not be ledgered nor advance the cursor; the result
# log (the source of truth) is already complete.
[ "$(result_count cod-alert.alerts "$DATA_MAIN")" = "6" ] || fail "5: result log lost events while broker was offline"
[ "$(result_count cod-alert.alerts.projection "$DATA_MAIN")" = "4" ] || fail "5: ledger advanced while the broker was offline"
[ "$(received_lines "$WORK/main-broker.received")" = "3" ] || fail "5: MQTT payloads appeared while broker was offline"
[ "$(publish_details "$WORK/main-broker.facts")" = "3" ] || fail "5: broker facts advanced while broker was offline"
kill -0 "$FLOW_PID" 2>/dev/null || fail "5: flow run exited while the projector was retrying a dead broker"
pass "5b. broker offline: cycle 3 accumulated in the result log; projector retried without ledger/cursor advance"

# Bring the broker back on the same port; the retry must catch up.
python3 "$ROOT/scripts/mqtt_test_broker.py" --listen "127.0.0.1:$PORT_MAIN" --route \
  --facts "$WORK/main-broker.facts" --received "$WORK/main-broker.received" \
  >> "$WORK/main-broker.log" 2>&1 </dev/null &
MAIN_BROKER_PID=$!
wait_listen "$PORT_MAIN" 80 || { tail -10 "$WORK/main-broker.log" >&2; fail "5: restarted broker did not listen"; }
catch_up() {
  [ "$(received_lines "$WORK/main-broker.received")" = "4" ] &&
    [ "$(result_count cod-alert.alerts.projection "$DATA_MAIN")" = "6" ] &&
    [ "$(publish_details "$WORK/main-broker.facts")" = "4" ] &&
    [ "$(result_count cod-alert.alerts "$DATA_MAIN")" = "6" ]
}
wait_until "projector catch-up after broker returned" 400 catch_up ||
  fail "5: projector did not deliver the backlog after the broker came back"
stop_flow
reap_data "$DATA_MAIN"

"$EXE" consume --topic cod-alert.alerts --from 0 --data-dir "$DATA_MAIN" > "$WORK/main-result-6.out" 2> "$WORK/main-result-6.err" ||
  { cat "$WORK/main-result-6.err" >&2; fail "5: consume result log failed"; }
"$EXE" consume --topic cod-alert.alerts.projection --from 0 --data-dir "$DATA_MAIN" > "$WORK/main-ledger-6.out" 2> "$WORK/main-ledger-6.err" ||
  { cat "$WORK/main-ledger-6.err" >&2; fail "5: consume ledger failed"; }
if ! python3 - "$FIX" "$WORK" "$V2" <<'PY' > "$WORK/check-leg5.out" 2>&1
import json
import sys

fix, work, v2 = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, fix)
import checklib as c

topic = "moonflux/v1/results/prod/stock/cod-alert"
result_rows = c.read_consume(work + "/main-result-6.out")
ledger_rows = c.read_consume(work + "/main-ledger-6.out")
assert len(result_rows) == 6, len(result_rows)
assert len(ledger_rows) == 6, len(ledger_rows)
values = c.values(result_rows)
old_values = c.read_lines(work + "/main-result-4.txt")
old_ledger = c.read_lines(work + "/main-ledger-4.txt")
old_received = c.read_lines(work + "/main-received-3.txt")

assert values[:4] == old_values, "the offline cycle rewrote old result records"
f3, r3 = json.loads(values[4]), json.loads(values[5])
c.expect_event(f3, pipeline="cod-alert", rule_id="cod_run", status="FIRING", notify_reason="critical-cod")
c.expect_event(r3, pipeline="cod-alert", rule_id="cod_run", status="RESOLVED", notify_reason="critical-cod")
assert f3["data"]["value"] == 327 and f3["data"]["count"] == 8 and f3["data"]["firstAt"] == "2026-12-28T04:00:00.000Z", f3["data"]
assert f3["event_time"] == r3["event_time"] == "2026-12-28T11:00:00.000Z", (f3["event_time"], r3["event_time"])
assert f3["sequence"] == r3["sequence"] == 1798455600000, (f3["sequence"], r3["sequence"])
assert r3["data"]["value"] == 290 and f3["alert_id"] == r3["alert_id"], r3["data"]

received = c.read_lines(work + "/main-broker.received")
assert len(received) == 4, len(received)
assert received[:3] == old_received, "backfill re-published or reordered old MQTT payloads"
assert received[3] == values[5], "backfill did not deliver the newly matching RESOLVED payload"
assert values[4] not in received, "the new FIRING must not be published under the changed policy"
facts = c.broker_facts(work + "/main-broker.facts")
assert len(c.publish_lines(facts, topic=topic, qos=1, retain=0)) == 4, facts

new_ledger = c.values(ledger_rows)
assert new_ledger[:4] == old_ledger, "backfill rewrote old ledger records"
c.expect_ledger(ledger_rows[4], f3, projected=False, reason="default-false", policy_version=v2, mqtt_topic=topic, pipeline="cod-alert")
c.expect_ledger(ledger_rows[5], r3, projected=True, reason="include:resolved-only", policy_version=v2, mqtt_topic=topic, pipeline="cod-alert")

with open(work + "/main-result-6.txt", "w", encoding="utf-8") as fh:
    fh.write("\n".join(values) + "\n")
with open(work + "/main-ledger-6.txt", "w", encoding="utf-8") as fh:
    fh.write("\n".join(new_ledger) + "\n")
PY
then
  cat "$WORK/check-leg5.out" >&2
  fail "5: broker-offline backfill assertions failed"
fi
pass "5c. broker back: projector retried and delivered exactly the new RESOLVED; result log intact (6 events), ledger 6, old records unchanged"

# 5d. A final restart after catch-up is again duplicate-free.
"$EXE" flow run --name cod-alert --data-dir "$DATA_MAIN" --cli "$EXE" \
  > "$WORK/flow-final.out" 2> "$WORK/flow-final.err" </dev/null &
FLOW_PID=$!
for _ in $(seq 1 10); do
  kill -0 "$FLOW_PID" 2>/dev/null || { cat "$WORK/flow-final.err" >&2; fail "5: flow run exited on the final restart"; }
  [ "$(received_lines "$WORK/main-broker.received")" = "4" ] || fail "5: final restart re-published an event"
  [ "$(result_count cod-alert.alerts.projection "$DATA_MAIN")" = "6" ] || fail "5: final restart appended ledger records"
  [ "$(result_count cod-alert.alerts "$DATA_MAIN")" = "6" ] || fail "5: final restart changed the result log"
  sleep 0.1
done
stop_flow
reap_data "$DATA_MAIN"
stop_pid "${MAIN_BROKER_PID:-}"
MAIN_BROKER_PID=""
pass "5d. post-backfill restart: no re-publish, no new ledger record"

echo "E2E-P189-RESULT-BUS: $PASS passed"
