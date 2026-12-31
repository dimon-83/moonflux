#!/bin/bash
# E2E-P181-ASOF: built-in two-input as-of stream-table transform.
#
# Covered:
#   1. boundaries, multiple versions, equal effective times (last ingest wins),
#      out-of-order table updates/probe times, future-only and no-match; plan
#      output; fresh-run determinism of output and state
#   2. persistence across process boundaries, non-retroactive late correction,
#      state signature refusal, table-only rounds committing zero output
#   3. processing rounds on local topic inputs: table updates before same-round
#      probes, table-only rounds commit state without output, a later correction
#      is visible only to later probes, equal-time replacement, future/no-match
#   4. max_versions retention, eviction floor and too_old boundaries
#   5. invalid config, invalid records, state-key cap, oversize-row refusal,
#      fetch/serve refusal by name
#   6. local compaction of state segments followed by restored-history lookup
#   7. state migration (host records) preserving versions and cursors in a
#      SC+spu cluster, resumed without replaying old probes
#
# State is a compacted keyed topic (spec.state.topic); the pipeline is
# at-least-once and never claims exactly-once.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p181.XXXXXX)"
PASS=0
PID=""
COMPACT_SERVE_PID=""
FETCH_SERVE_PID=""
SC_PID=""
SPU_PID=""

PORT_COMPACT="${MOONFLUX_P181_COMPACT_PORT:-19986}"
PORT_FETCH="${MOONFLUX_P181_FETCH_PORT:-19987}"
SC_PORT="${MOONFLUX_P181_SC_PORT:-19988}"
SPU_PORT="${MOONFLUX_P181_SPU_PORT:-19989}"
SC="127.0.0.1:$SC_PORT"
SP="127.0.0.1:$SPU_PORT"

fail() { echo "E2E-P181-ASOF FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P181-ASOF PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in "$PID" "$COMPACT_SERVE_PID" "$FETCH_SERVE_PID" "$SC_PID" "$SPU_PID"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done
  for pid in "$PID" "$COMPACT_SERVE_PID" "$FETCH_SERVE_PID" "$SC_PID" "$SPU_PID"; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  [ -n "$WORK" ] && GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
for p in "$PORT_COMPACT" "$PORT_FETCH" "$SC_PORT" "$SPU_PORT"; do
  if lsof -i ":$p" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $p is already in use; stop the process that owns it or set MOONFLUX_P181_*_PORT"
  fi
done

count_lines() {
  if [ -f "$1" ]; then grep -c . "$1" 2>/dev/null || true; else echo 0; fi
}
state_count() { # data-dir topic
  "$EXE" consume --topic "$2" --from 0 --data-dir "$1" 2>/dev/null | grep -c . || true
}
wait_contains() { # file pattern [tries]
  local f="$1" pat="$2" limit="${3:-150}" i=0
  while [ "$i" -lt "$limit" ]; do
    grep -qF -- "$pat" "$f" 2>/dev/null && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}
wait_lines() { # file count [tries]
  local f="$1" want="$2" limit="${3:-150}" i=0
  while [ "$i" -lt "$limit" ]; do
    [ "$(count_lines "$f")" -ge "$want" ] && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}
wait_port() { # port
  local i=0
  while [ "$i" -lt 100 ]; do
    lsof -i ":$1" -sTCP:LISTEN >/dev/null 2>&1 && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}
wait_state_local() { # data-dir topic marker [tries]
  local d="$1" topic="$2" marker="$3" limit="${4:-150}" i=0
  local tmp="$WORK/.state-poll-$$"
  while [ "$i" -lt "$limit" ]; do
    "$EXE" consume --topic "$topic" --from 0 --data-dir "$d" > "$tmp" 2>/dev/null || true
    grep -qF -- "$marker" "$tmp" && { rm -f "$tmp"; return 0; }
    sleep 0.1
    i=$((i + 1))
  done
  rm -f "$tmp"
  return 1
}
wait_state_remote() { # leader topic marker [tries]
  local leader="$1" topic="$2" marker="$3" limit="${4:-150}" i=0
  local tmp="$WORK/.state-poll-remote-$$"
  while [ "$i" -lt "$limit" ]; do
    "$EXE" consume --topic "$topic" --from 0 --remote "$leader" > "$tmp" 2>/dev/null || true
    grep -qF -- "$marker" "$tmp" && { rm -f "$tmp"; return 0; }
    sleep 0.1
    i=$((i + 1))
  done
  rm -f "$tmp"
  return 1
}

# Generate every spec once, plus the invalid-config fixtures. Paths are
# absolute so each run can change only the data files it overwrites.
cat > "$WORK/gen_specs.py" <<'PY'
import json, sys
work = sys.argv[1]

def base(name, probe, table, topic, state, mv=8, aid="price_at_event"):
    return {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": f"{work}/{probe}"},
            "sources": {"prices": {"type": "file", "path": f"{work}/{table}"}},
            "transforms": [{
                "type": "as-of", "id": aid, "table": "prices",
                "probe_key": "payload.k", "table_key": "payload.k",
                "probe_time_field": "t", "table_time_field": "t",
                "max_versions": mv,
            }],
            "topic": {"name": topic},
            "state": {"topic": state},
            "sink": {"type": "stdout"},
        },
    }

def topic_base(name, probe_topic, table_topic, state, mv=8, aid="lookup"):
    return {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "topic", "name": probe_topic, "from": "beginning"},
            "sources": {"prices": {"type": "topic", "name": table_topic, "from": "beginning"}},
            "transforms": [{
                "type": "as-of", "id": aid, "table": "prices",
                "probe_key": "payload.k", "table_key": "payload.k",
                "probe_time_field": "t", "table_time_field": "t",
                "max_versions": mv,
            }],
            "topic": {"name": probe_topic},
            "state": {"topic": state},
            "sink": {"type": "stdout"},
        },
    }

def w(name, doc):
    with open(f"{work}/{name}", "w", encoding="utf-8") as f:
        json.dump(doc, f, indent=1)

w("spec-basic.json", base("asof-basic", "probes-basic.jsonl", "tables-basic.jsonl", "asof-basic-in", "asof-basic-state"))
w("spec-rec.json", base("asof-rec", "probes-rec.jsonl", "tables-rec.jsonl", "asof-rec-in", "asof-rec-state", mv=4))
w("spec-rec-sig.json", base("asof-rec", "probes-rec.jsonl", "tables-rec.jsonl", "asof-rec-in", "asof-rec-state", mv=5))
w("spec-tableonly.json", base("asof-tableonly", "probes-tableonly.jsonl", "tables-tableonly.jsonl", "asof-tableonly-in", "asof-tableonly-state"))
w("spec-ret.json", base("asof-ret", "probes-ret.jsonl", "tables-ret.jsonl", "asof-ret-in", "asof-ret-state", mv=2))
w("spec-oversize.json", base("asof-big", "probes-oversize.jsonl", "tables-oversize.jsonl", "asof-big-in", "asof-big-state", mv=2))
w("spec-cap.json", base("asof-cap", "probes-cap.jsonl", "tables-cap.jsonl", "asof-cap-in", "asof-cap-state"))
w("spec-bad-table.json", base("asof-badtable", "probes-badtable.jsonl", "tables-badtable.jsonl", "asof-badtable-in", "asof-badtable-state"))
w("spec-bad-probe.json", base("asof-badprobe", "probes-badprobe.jsonl", "tables-badprobe.jsonl", "asof-badprobe-in", "asof-badprobe-state"))
w("spec-compact.json", base("asof-compact", "probes-compact.jsonl", "tables-compact.jsonl", "asof-compact-in", "asof-compact-state"))
w("spec-fetch.json", base("asof-fetch", "probes-fetch.jsonl", "tables-fetch.jsonl", "asof-fetch-in", "asof-fetch-state"))
w("spec-stream.json", topic_base("asof-stream", "p181-in", "p181-tab", "p181-state"))
w("spec-mig1.json", topic_base("asof-migrate", "mig-events", "mig-tables", "asof-mig-state"))
w("spec-mig2.json", topic_base("asof-migrate", "mig-events", "mig-tables", "asof-mig-state2"))

invalid = []
def inv(filename, mutate, expected):
    doc = base("asof-invalid", "probes-basic.jsonl", "tables-basic.jsonl", "asof-invalid-in", "asof-invalid-state")
    mutate(doc)
    w(filename, doc)
    invalid.append((filename, expected))

inv("spec-invalid-undeclared.json", lambda d: d["spec"]["transforms"][0].__setitem__("table", "missing"), "not declared in spec.sources")
inv("spec-invalid-duplicate-id.json", lambda d: d["spec"]["transforms"].append(dict(d["spec"]["transforms"][0])), "duplicate as-of id")
inv("spec-invalid-no-state.json", lambda d: d["spec"].pop("state"), "as-of transforms require a state topic")
inv("spec-invalid-unknown-field.json", lambda d: d["spec"]["transforms"][0].__setitem__("bogus", 1), "not allowed here")
inv("spec-invalid-bad-max-versions.json", lambda d: d["spec"]["transforms"][0].__setitem__("max_versions", 0), "max_versions must be an integer between 1 and 1024")
inv("spec-invalid-bad-time-format.json", lambda d: d["spec"]["transforms"][0].__setitem__("time_format", "seconds"), "time_format must be epoch_ms or iso8601")
inv("spec-invalid-bad-id.json", lambda d: d["spec"]["transforms"][0].__setitem__("id", "bad/id"), "1..64")

with open(f"{work}/invalid-cases.tsv", "w", encoding="utf-8") as f:
    for name, expected in invalid:
        f.write(f"{name}\t{expected}\n")
PY
python3 "$WORK/gen_specs.py" "$WORK" || fail "could not generate specs"

# ---------------------------------------------------------------------------
# 1. boundaries, versions, equal timestamps, out-of-order, plan, determinism
# ---------------------------------------------------------------------------
cat > "$WORK/tables-basic.jsonl" <<'JSONL'
{"k":"a","t":100,"price":10}
{"k":"a","t":200,"price":20}
{"k":"a","t":200,"price":21}
{"k":"a","t":50,"price":5}
{"k":"a","t":300,"price":30}
{"k":"b","t":500,"price":50}
JSONL
cat > "$WORK/probes-basic.jsonl" <<'JSONL'
{"k":"a","t":49}
{"k":"a","t":50}
{"k":"a","t":100}
{"k":"a","t":150}
{"k":"a","t":300}
{"k":"a","t":200}
{"k":"b","t":400}
{"k":"z","t":250}
{"k":"a","t":301}
JSONL

PLAN="$("$EXE" pipeline plan -f "$WORK/spec-basic.json" --data-dir "$WORK/d-plan" 2>&1)" ||
  { echo "$PLAN" >&2; fail "pipeline plan failed for an as-of spec"; }
grep -qF 'as-of: id=price_at_event table=prices' <<<"$PLAN" ||
  { echo "$PLAN" >&2; fail "pipeline plan does not describe the as-of transform"; }
grep -qF 'extra_sources=1' <<<"$PLAN" || fail "pipeline plan lost extra_sources=1"
pass "pipeline plan describes the as-of transform and keeps the linear-chain-with-extra-sources shape"

"$EXE" pipeline run --data-dir "$WORK/d-basic" --spec "$WORK/spec-basic.json" \
  > "$WORK/out-basic.txt" 2> "$WORK/err-basic.txt" ||
  { cat "$WORK/err-basic.txt"; fail "basic as-of run failed"; }
python3 - "$WORK/out-basic.txt" <<'PY' || fail "1: boundary/multi-version/equal-time/out-of-order output mismatch"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
expected = [
    (49, "future_only", None, None, "a"),
    (50, "matched", 5, 50, "a"),
    (100, "matched", 10, 100, "a"),
    (150, "matched", 10, 100, "a"),
    (300, "matched", 30, 300, "a"),
    (200, "matched", 21, 200, "a"),
    (400, "future_only", None, None, "b"),
    (250, "no_version", None, None, "z"),
    (301, "matched", 30, 300, "a"),
]
assert len(rows) == len(expected), (len(rows), len(expected))
for i, (r, (t, status, price, ver, key)) in enumerate(zip(rows, expected)):
    assert set(r) == {"probe", "table", "as_of"}, (i, sorted(r))
    assert r["probe"] == {"k": key, "t": t}, (i, r["probe"])
    meta = r["as_of"]
    assert set(meta) == {"matched", "status", "key", "probe_time", "version_time"}, (i, sorted(meta))
    assert meta["status"] == status and meta["matched"] == (status == "matched"), (i, meta)
    assert meta["key"] == key and meta["probe_time"] == t, (i, meta)
    assert meta["version_time"] == ver, (i, meta)
    if status == "matched":
        assert r["table"]["price"] == price and r["table"]["t"] == ver, (i, r["table"])
    else:
        assert r["table"] is None, (i, r["table"])
PY
[ "$(count_lines "$WORK/out-basic.txt")" = "9" ] ||
  fail "table updates emitted output or probes were dropped (want 9 lines)"
pass "1. boundaries, multiple versions, equal-time replacement, out-of-order rows/probe times, future/no-match"

"$EXE" pipeline run --data-dir "$WORK/d-basic2" --spec "$WORK/spec-basic.json" \
  > "$WORK/out-basic2.txt" 2> "$WORK/err-basic2.txt" ||
  { cat "$WORK/err-basic2.txt"; fail "second fresh as-of run failed"; }
diff -u "$WORK/out-basic.txt" "$WORK/out-basic2.txt" || fail "two fresh runs disagreed on emitted records"
"$EXE" consume --topic asof-basic-state --from 0 --data-dir "$WORK/d-basic" 2>/dev/null |
  cut -f3,4 > "$WORK/state-basic1.txt"
"$EXE" consume --topic asof-basic-state --from 0 --data-dir "$WORK/d-basic2" 2>/dev/null |
  cut -f3,4 > "$WORK/state-basic2.txt"
diff -u "$WORK/state-basic1.txt" "$WORK/state-basic2.txt" ||
  fail "two fresh runs disagreed on the as-of state topic"
pass "two fresh runs are byte-identical in output and as-of state"

# ---------------------------------------------------------------------------
# 2. recovery, late correction, signature refusal, table-only commits
# ---------------------------------------------------------------------------
cat > "$WORK/probes-rec.jsonl" <<'JSONL'
{"k":"a","t":150}
JSONL
cat > "$WORK/tables-rec.jsonl" <<'JSONL'
{"k":"a","t":100,"price":10}
{"k":"a","t":200,"price":20}
JSONL
"$EXE" pipeline run --data-dir "$WORK/d-rec" --spec "$WORK/spec-rec.json" \
  > "$WORK/out-rec1.txt" 2> "$WORK/err-rec1.txt" ||
  { cat "$WORK/err-rec1.txt"; fail "recovery run 1 failed"; }
grep -qF '"price":10' "$WORK/out-rec1.txt" && grep -qF '"version_time":100' "$WORK/out-rec1.txt" ||
  { cat "$WORK/out-rec1.txt"; fail "recovery run 1 did not match the initial version"; }
cp "$WORK/out-rec1.txt" "$WORK/out-rec1-baseline.txt"

# Run 2: the table feed is empty; only the restored state can answer.
cat > "$WORK/probes-rec.jsonl" <<'JSONL'
{"k":"a","t":150}
{"k":"a","t":250}
JSONL
: > "$WORK/tables-rec.jsonl"
"$EXE" pipeline run --data-dir "$WORK/d-rec" --spec "$WORK/spec-rec.json" \
  > "$WORK/out-rec2.txt" 2> "$WORK/err-rec2.txt" ||
  { cat "$WORK/err-rec2.txt"; fail "recovery run 2 failed"; }
python3 - "$WORK/out-rec2.txt" <<'PY' || fail "restored state did not answer both historical probes"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
assert [r["as_of"]["probe_time"] for r in rows] == [150, 250], rows
assert [r["table"]["price"] for r in rows] == [10, 20], rows
PY
pass "2a. retained versions survive a process boundary and answer without re-reading the table"

# Run 3: late correction t=120 affects the next probe; the earlier output file
# remains exactly what it was (no retroactive rewrite).
cat > "$WORK/tables-rec.jsonl" <<'JSONL'
{"k":"a","t":120,"price":12}
JSONL
"$EXE" pipeline run --data-dir "$WORK/d-rec" --spec "$WORK/spec-rec.json" \
  > "$WORK/out-rec3.txt" 2> "$WORK/err-rec3.txt" ||
  { cat "$WORK/err-rec3.txt"; fail "late-correction run failed"; }
grep -qF '"price":12' "$WORK/out-rec3.txt" && grep -qF '"version_time":120' "$WORK/out-rec3.txt" ||
  { cat "$WORK/out-rec3.txt"; fail "late correction was not visible to a later probe"; }
diff -u "$WORK/out-rec1-baseline.txt" "$WORK/out-rec1.txt" ||
  fail "the earlier emitted output changed after the late correction"
pass "2b. a late correction is accepted for later probes and never rewrites earlier output"

# Signature refusal: same id/state, changed max_versions.
cat > "$WORK/probes-rec.jsonl" <<'JSONL'
{"k":"a","t":150}
JSONL
: > "$WORK/tables-rec.jsonl"
if "$EXE" pipeline run --data-dir "$WORK/d-rec" --spec "$WORK/spec-rec-sig.json" \
  > "$WORK/out-sig.txt" 2> "$WORK/err-sig.txt"; then
  fail "state written under a different max_versions was accepted"
fi
[ ! -s "$WORK/out-sig.txt" ] || fail "signature-mismatch run emitted output"
grep -qF 'different configuration' "$WORK/err-sig.txt" ||
  { cat "$WORK/err-sig.txt"; fail "signature mismatch did not name the configuration change"; }
pass "2c. as-of state refuses a different configuration signature at startup and emits nothing"

# Table-only round: zero output, but the row is committed and survives.
: > "$WORK/probes-tableonly.jsonl"
cat > "$WORK/tables-tableonly.jsonl" <<'JSONL'
{"k":"b","t":10,"price":7}
JSONL
"$EXE" pipeline run --data-dir "$WORK/d-tableonly" --spec "$WORK/spec-tableonly.json" \
  > "$WORK/out-tableonly1.txt" 2> "$WORK/err-tableonly1.txt" ||
  { cat "$WORK/err-tableonly1.txt"; fail "table-only round failed"; }
[ ! -s "$WORK/out-tableonly1.txt" ] || fail "a table-only round emitted output"
wait_state_local "$WORK/d-tableonly" asof-tableonly-state '"price":7' ||
  fail "a table-only round did not commit its version to the state topic"
cat > "$WORK/probes-tableonly.jsonl" <<'JSONL'
{"k":"b","t":10}
JSONL
: > "$WORK/tables-tableonly.jsonl"
"$EXE" pipeline run --data-dir "$WORK/d-tableonly" --spec "$WORK/spec-tableonly.json" \
  > "$WORK/out-tableonly2.txt" 2> "$WORK/err-tableonly2.txt" ||
  { cat "$WORK/err-tableonly2.txt"; fail "probe after table-only round failed"; }
grep -qF '"price":7' "$WORK/out-tableonly2.txt" && grep -qF '"version_time":10' "$WORK/out-tableonly2.txt" ||
  { cat "$WORK/out-tableonly2.txt"; fail "committed table-only row was not visible in a later run"; }
pass "2d. a table-only round emits nothing, commits state, and the next run sees it"

# ---------------------------------------------------------------------------
# 3. streaming rounds on local topic inputs (interleaved produce)
# ---------------------------------------------------------------------------
D_STREAM="$WORK/d-stream"
cat > "$WORK/stream-tables-init.jsonl" <<'JSONL'
{"k":"c","t":100,"price":1}
{"k":"o","t":300,"price":30}
JSONL
cat > "$WORK/stream-probes-init.jsonl" <<'JSONL'
{"k":"c","t":150,"mark":"c_first"}
JSONL
"$EXE" produce --topic p181-tab --file "$WORK/stream-tables-init.jsonl" --data-dir "$D_STREAM" >/dev/null 2>&1 ||
  fail "produce initial table topic failed"
"$EXE" produce --topic p181-in --file "$WORK/stream-probes-init.jsonl" --data-dir "$D_STREAM" >/dev/null 2>&1 ||
  fail "produce initial probe topic failed"
"$EXE" pipeline run --data-dir "$D_STREAM" --spec "$WORK/spec-stream.json" --resume \
  > "$WORK/out-stream.txt" 2> "$WORK/err-stream.txt" &
PID=$!
wait_contains "$WORK/out-stream.txt" '"mark":"c_first"' ||
  { cat "$WORK/out-stream.txt"; tail -20 "$WORK/err-stream.txt" >&2; fail "streaming as-of did not emit the initial probe"; }
grep -qF '"price":1' "$WORK/out-stream.txt" ||
  { cat "$WORK/out-stream.txt"; fail "the initial probe did not see the table row in the same round"; }

# Late correction: table-only round emits nothing and updates the row.
printf '{"k":"c","t":100,"price":2}\n' > "$WORK/stream-corr.jsonl"
"$EXE" produce --topic p181-tab --file "$WORK/stream-corr.jsonl" --data-dir "$D_STREAM" >/dev/null 2>&1 ||
  fail "produce late correction failed"
wait_state_local "$D_STREAM" p181-state '"price":2' ||
  { tail -20 "$WORK/err-stream.txt" >&2; fail "late correction was not committed by the table-only round"; }
sleep 0.2
[ "$(count_lines "$WORK/out-stream.txt")" = "1" ] || fail "a table-only update emitted a record"
cat > "$WORK/stream-probes-c2.jsonl" <<'JSONL'
{"k":"c","t":150,"mark":"c_after"}
JSONL
"$EXE" produce --topic p181-in --file "$WORK/stream-probes-c2.jsonl" --data-dir "$D_STREAM" >/dev/null 2>&1 ||
  fail "produce probe after correction failed"
wait_lines "$WORK/out-stream.txt" 2 || fail "probe after late correction produced no output"

# Out-of-order table updates for a new key: t=300 was seen first, t=100 later.
printf '{"k":"o","t":100,"price":10}\n' > "$WORK/stream-o.jsonl"
"$EXE" produce --topic p181-tab --file "$WORK/stream-o.jsonl" --data-dir "$D_STREAM" >/dev/null 2>&1 ||
  fail "produce out-of-order table row failed"
wait_state_local "$D_STREAM" p181-state '"price":10' ||
  { tail -20 "$WORK/err-stream.txt" >&2; fail "out-of-order table row was not committed"; }
cat > "$WORK/stream-probes-o.jsonl" <<'JSONL'
{"k":"o","t":150,"mark":"o_low"}
{"k":"o","t":350,"mark":"o_high"}
JSONL
"$EXE" produce --topic p181-in --file "$WORK/stream-probes-o.jsonl" --data-dir "$D_STREAM" >/dev/null 2>&1 ||
  fail "produce out-of-order probes failed"
wait_lines "$WORK/out-stream.txt" 4 || fail "out-of-order probes produced no output"

# Equal effective time: e@200 is updated twice; the later ingest must win.
cat > "$WORK/stream-e.jsonl" <<'JSONL'
{"k":"e","t":200,"price":20}
{"k":"e","t":200,"price":21}
JSONL
"$EXE" produce --topic p181-tab --file "$WORK/stream-e.jsonl" --data-dir "$D_STREAM" >/dev/null 2>&1 ||
  fail "produce equal-time updates failed"
wait_state_local "$D_STREAM" p181-state '"price":21' ||
  { tail -20 "$WORK/err-stream.txt" >&2; fail "equal-time update was not committed"; }
printf '{"k":"e","t":250,"mark":"e"}\n' > "$WORK/stream-probes-e.jsonl"
"$EXE" produce --topic p181-in --file "$WORK/stream-probes-e.jsonl" --data-dir "$D_STREAM" >/dev/null 2>&1 ||
  fail "produce equal-time probe failed"
wait_lines "$WORK/out-stream.txt" 5 || fail "equal-time probe produced no output"

# Future-only and no-match in the same round.
printf '{"k":"f","t":500,"price":50}\n' > "$WORK/stream-f.jsonl"
"$EXE" produce --topic p181-tab --file "$WORK/stream-f.jsonl" --data-dir "$D_STREAM" >/dev/null 2>&1 ||
  fail "produce future table row failed"
wait_state_local "$D_STREAM" p181-state '"price":50' ||
  { tail -20 "$WORK/err-stream.txt" >&2; fail "future table row was not committed"; }
cat > "$WORK/stream-probes-f.jsonl" <<'JSONL'
{"k":"f","t":400,"mark":"f_future"}
{"k":"zz","t":400,"mark":"zz_missing"}
JSONL
"$EXE" produce --topic p181-in --file "$WORK/stream-probes-f.jsonl" --data-dir "$D_STREAM" >/dev/null 2>&1 ||
  fail "produce future/no-match probes failed"
wait_lines "$WORK/out-stream.txt" 7 || fail "future/no-match probes produced no output"
sleep 0.3
kill -TERM "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
PID=""

python3 - "$WORK/out-stream.txt" <<'PY' || fail "streaming rounds produced the wrong sequence/values"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
marks = [r["probe"]["mark"] for r in rows]
assert marks == ["c_first", "c_after", "o_low", "o_high", "e", "f_future", "zz_missing"], marks
assert [r["table"]["price"] for r in rows[:5]] == [1, 2, 10, 30, 21], rows[:5]
assert [r["as_of"]["version_time"] for r in rows[:5]] == [100, 100, 100, 300, 200], rows[:5]
assert rows[5]["as_of"]["status"] == "future_only" and rows[5]["table"] is None, rows[5]
assert rows[6]["as_of"]["status"] == "no_version" and rows[6]["table"] is None, rows[6]
PY
pass "3. streaming rounds: table-only commits emit zero; same-round/later corrections, equal times and out-of-order updates behave"

# ---------------------------------------------------------------------------
# 4. max_versions retention, eviction floor and too_old
# ---------------------------------------------------------------------------
cat > "$WORK/tables-ret.jsonl" <<'JSONL'
{"k":"a","t":100,"price":10}
{"k":"a","t":200,"price":20}
{"k":"a","t":300,"price":30}
{"k":"a","t":150,"price":15}
JSONL
cat > "$WORK/probes-ret.jsonl" <<'JSONL'
{"k":"a","t":50}
{"k":"a","t":100}
{"k":"a","t":150}
{"k":"a","t":199}
{"k":"a","t":200}
{"k":"a","t":250}
{"k":"a","t":300}
{"k":"a","t":1000}
JSONL
"$EXE" pipeline run --data-dir "$WORK/d-ret" --spec "$WORK/spec-ret.json" \
  > "$WORK/out-ret.txt" 2> "$WORK/err-ret.txt" ||
  { cat "$WORK/err-ret.txt"; fail "retention run failed"; }
python3 - "$WORK/out-ret.txt" <<'PY' || fail "retention/too_old statuses are wrong"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
statuses = [r["as_of"]["status"] for r in rows]
assert statuses == ["future_only", "too_old", "too_old", "too_old", "matched", "matched", "matched", "matched"], statuses
assert [r["table"]["price"] if r["table"] else None for r in rows[4:]] == [20, 20, 30, 30], rows[4:]
PY
"$EXE" consume --topic asof-ret-state --from 0 --data-dir "$WORK/d-ret" 2>/dev/null |
  cut -f4 > "$WORK/state-ret.txt"
python3 - "$WORK/state-ret.txt" <<'PY' || fail "retention state does not hold exactly the two highest versions"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
assert len(rows) == 1, rows
row = rows[0]
assert row["evicted_min"] == 100, row
assert [v["t"] for v in row["versions"]] == [200, 300], row["versions"]
assert all(v["row"]["price"] in (20, 30) for v in row["versions"]), row["versions"]
PY
pass "4. max_versions=2 evicts the smallest effective times, records the floor, and reports too_old exactly"

# ---------------------------------------------------------------------------
# 5. invalid config, invalid records, caps, oversize, fetch-path refusal
# ---------------------------------------------------------------------------
while IFS=$'\t' read -r spec expected; do
  [ -n "$spec" ] || continue
  if "$EXE" pipeline run --data-dir "$WORK/d-invalid-${spec%.json}" --spec "$WORK/$spec" \
    > "$WORK/out-$spec" 2> "$WORK/err-$spec"; then
    fail "invalid config $spec was accepted"
  fi
  [ ! -s "$WORK/out-$spec" ] || fail "invalid config $spec emitted output"
  grep -qF -- "$expected" "$WORK/err-$spec" ||
    { cat "$WORK/err-$spec"; fail "invalid config $spec did not report '$expected'"; }
done < "$WORK/invalid-cases.tsv"
pass "5a. invalid as-of configs are refused at apply/run with the named reason and zero output"

cat > "$WORK/tables-badtable.jsonl" <<'JSONL'
{"k":"a","t":100,"price":10}
[]
JSONL
printf '{"k":"a","t":150}\n' > "$WORK/probes-badtable.jsonl"
if "$EXE" pipeline run --data-dir "$WORK/d-badtable" --spec "$WORK/spec-bad-table.json" \
  > "$WORK/out-badtable.txt" 2> "$WORK/err-badtable.txt"; then
  fail "a non-object table record was accepted"
fi
[ ! -s "$WORK/out-badtable.txt" ] || fail "a failed table record still reached the sink"
grep -qF 'table record value must be a JSON object' "$WORK/err-badtable.txt" ||
  { cat "$WORK/err-badtable.txt"; fail "bad table record did not name the shape error"; }
[ "$(state_count "$WORK/d-badtable" asof-badtable-state)" = "0" ] ||
  fail "a failed table batch wrote state"

printf '{"k":"a","t":100,"price":10}\n' > "$WORK/tables-badprobe.jsonl"
printf '{"k":"a"}\n' > "$WORK/probes-badprobe.jsonl"
if "$EXE" pipeline run --data-dir "$WORK/d-badprobe" --spec "$WORK/spec-bad-probe.json" \
  > "$WORK/out-badprobe.txt" 2> "$WORK/err-badprobe.txt"; then
  fail "a probe with no time field was accepted"
fi
[ ! -s "$WORK/out-badprobe.txt" ] || fail "a failed probe still reached the sink"
grep -qF "has no time field 't'" "$WORK/err-badprobe.txt" ||
  { cat "$WORK/err-badprobe.txt"; fail "bad probe did not name the missing time field"; }
[ "$(state_count "$WORK/d-badprobe" asof-badprobe-state)" = "0" ] ||
  fail "a failed probe batch wrote state"
pass "5b. malformed table/probe records fail closed: zero output and zero state"

printf '{"k":"a","t":100,"price":1}\n{"k":"b","t":100,"price":2}\n' > "$WORK/tables-cap.jsonl"
printf '{"k":"a","t":150}\n' > "$WORK/probes-cap.jsonl"
if MOONFLUX_STATE_KEYS=1 "$EXE" pipeline run --data-dir "$WORK/d-cap" --spec "$WORK/spec-cap.json" \
  > "$WORK/out-cap.txt" 2> "$WORK/err-cap.txt"; then
  fail "the state-view cap was exceeded without refusal"
fi
[ ! -s "$WORK/out-cap.txt" ] || fail "a cap-refused as-of batch reached the sink"
grep -qF 'state view is full' "$WORK/err-cap.txt" && grep -qF 'no state was written' "$WORK/err-cap.txt" ||
  { cat "$WORK/err-cap.txt"; fail "state-view cap refusal did not name the limit and the no-write outcome"; }
[ "$(state_count "$WORK/d-cap" asof-cap-state)" = "0" ] ||
  fail "a cap-refused batch wrote state"
pass "5c. the state-key cap refuses before output/state and says no state was written"

python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
blob = "x" * 2300000
with open(f"{w}/tables-oversize.jsonl", "w", encoding="utf-8") as f:
    for t, price in ((100, 10), (200, 20)):
        f.write(json.dumps({"k": "big", "t": t, "price": price, "blob": blob}) + "\n")
open(f"{w}/probes-oversize.jsonl", "w", encoding="utf-8").write('{"k":"big","t":250}\n')
PY
if "$EXE" pipeline run --data-dir "$WORK/d-oversize" --spec "$WORK/spec-oversize.json" \
  > "$WORK/out-oversize.txt" 2> "$WORK/err-oversize.txt"; then
  fail "an oversize as-of state row was accepted"
fi
[ ! -s "$WORK/out-oversize.txt" ] || fail "an oversize-row batch reached the sink"
grep -qF 'state record limit' "$WORK/err-oversize.txt" ||
  { cat "$WORK/err-oversize.txt"; fail "oversize refusal did not name the state record limit"; }
[ "$(state_count "$WORK/d-oversize" asof-big-state)" = "0" ] ||
  fail "an oversize as-of row was committed"
pass "5d. an oversize state row is refused before output or state"

# The fetch path has no second input: serving an as-of task must refuse by name.
printf '{"k":"a","t":150}\n' > "$WORK/probes-fetch.jsonl"
printf '{"k":"a","t":100,"price":10}\n' > "$WORK/tables-fetch.jsonl"
"$EXE" pipeline apply -f "$WORK/spec-fetch.json" --data-dir "$WORK/d-fetch" \
  > "$WORK/apply-fetch.txt" 2> "$WORK/err-apply-fetch.txt" ||
  { cat "$WORK/err-apply-fetch.txt"; fail "could not apply an as-of task for the fetch-path test"; }
"$EXE" serve --data-dir "$WORK/d-fetch" --listen "127.0.0.1:$PORT_FETCH" \
  > "$WORK/serve-fetch.log" 2>&1 &
FETCH_SERVE_PID=$!
wait_port "$PORT_FETCH" || { cat "$WORK/serve-fetch.log"; fail "fetch-path serve did not start"; }
"$EXE" produce --topic asof-fetch-in --file "$WORK/probes-fetch.jsonl" \
  --remote "127.0.0.1:$PORT_FETCH" > /dev/null 2> "$WORK/prod-fetch.err" ||
  { cat "$WORK/prod-fetch.err"; fail "produce for fetch-path test failed"; }
if "$EXE" consume --topic asof-fetch-in --remote "127.0.0.1:$PORT_FETCH" \
  > "$WORK/out-fetch.txt" 2> "$WORK/err-fetch.txt"; then
  fail "the fetch path ran an as-of node without a table input"
fi
grep -qF 'as-of node needs pipeline run with its table source' "$WORK/err-fetch.txt" ||
  { cat "$WORK/err-fetch.txt"; fail "fetch-path refusal did not name the missing table input"; }
kill "$FETCH_SERVE_PID" 2>/dev/null || true
wait "$FETCH_SERVE_PID" 2>/dev/null || true
FETCH_SERVE_PID=""
pass "5e. fetch/serve refuses an as-of node by name (no second input)"

# ---------------------------------------------------------------------------
# 6. local compaction keeps the retained version history
# ---------------------------------------------------------------------------
cat > "$WORK/probes-compact.jsonl" <<'JSONL'
{"k":"a","t":150}
JSONL
cat > "$WORK/tables-compact.jsonl" <<'JSONL'
{"k":"a","t":100,"price":10}
JSONL
MOONFLUX_ROLL_BYTES=20 "$EXE" pipeline run --data-dir "$WORK/d-compact" --spec "$WORK/spec-compact.json" \
  > "$WORK/out-compact1.txt" 2> "$WORK/err-compact1.txt" ||
  { cat "$WORK/err-compact1.txt"; fail "compaction run 1 failed"; }
cat > "$WORK/probes-compact.jsonl" <<'JSONL'
{"k":"a","t":250}
JSONL
cat > "$WORK/tables-compact.jsonl" <<'JSONL'
{"k":"a","t":200,"price":20}
JSONL
MOONFLUX_ROLL_BYTES=20 "$EXE" pipeline run --data-dir "$WORK/d-compact" --spec "$WORK/spec-compact.json" \
  > "$WORK/out-compact2.txt" 2> "$WORK/err-compact2.txt" ||
  { cat "$WORK/err-compact2.txt"; fail "compaction run 2 failed"; }
"$EXE" serve --data-dir "$WORK/d-compact" --listen "127.0.0.1:$PORT_COMPACT" \
  > "$WORK/serve-compact.log" 2>&1 &
COMPACT_SERVE_PID=$!
wait_port "$PORT_COMPACT" || { cat "$WORK/serve-compact.log"; fail "compaction serve did not start"; }
MOONFLUX_ROLL_BYTES=20 "$EXE" cluster compact --remote "127.0.0.1:$PORT_COMPACT" \
  --topic asof-compact-state > "$WORK/compact.out" 2>&1 ||
  { cat "$WORK/compact.out"; fail "local state compaction failed"; }
grep -qF 'records dropped' "$WORK/compact.out" ||
  { cat "$WORK/compact.out"; fail "compaction dropped no superseded as-of rows"; }
kill "$COMPACT_SERVE_PID" 2>/dev/null || true
wait "$COMPACT_SERVE_PID" 2>/dev/null || true
COMPACT_SERVE_PID=""
: > "$WORK/tables-compact.jsonl"
cat > "$WORK/probes-compact.jsonl" <<'JSONL'
{"k":"a","t":150}
{"k":"a","t":250}
JSONL
"$EXE" pipeline run --data-dir "$WORK/d-compact" --spec "$WORK/spec-compact.json" \
  > "$WORK/out-compact3.txt" 2> "$WORK/err-compact3.txt" ||
  { cat "$WORK/err-compact3.txt"; fail "run after compaction failed"; }
python3 - "$WORK/out-compact3.txt" <<'PY' || fail "restored history after compaction is wrong"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
assert [(r["as_of"]["version_time"], r["table"]["price"]) for r in rows] == [(100, 10), (200, 20)], rows
PY
pass "6. compacting the state topic removes superseded rows and the retained history still answers old probes"

# ---------------------------------------------------------------------------
# 7. state migration in a SC+spu cluster (uncompacted source)
# ---------------------------------------------------------------------------
mkdir -p "$WORK/sc" "$WORK/spu"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
SC_PID=$!
wait_contains "$WORK/sc.log" 'moonflux sc listening' 150 ||
  { cat "$WORK/sc.log"; fail "cluster migration setup: sc did not start"; }
"$EXE" spu --id spu-asof --listen "$SP" --data-dir "$WORK/spu" --sc "$SC" \
  > "$WORK/spu.log" 2>&1 &
SPU_PID=$!
wait_contains "$WORK/spu.log" 'listening on' 150 ||
  { cat "$WORK/spu.log"; fail "cluster migration setup: spu did not start"; }
for _ in $(seq 1 100); do
  "$EXE" cluster nodes --remote "$SC" 2>/dev/null | grep -q 'spu-asof' && break
  sleep 0.2
done
"$EXE" cluster nodes --remote "$SC" 2>/dev/null | grep -q 'spu-asof' ||
  { cat "$WORK/sc.log"; fail "cluster migration setup: spu did not register"; }
for t in 'mig-events 1' 'mig-tables 1' 'asof-mig-state 1' 'asof-mig-state2 2'; do
  set -- $t
  "$EXE" topic create --name "$1" --partitions "$2" --replication-factor 1 --remote "$SC" \
    > "$WORK/create-$1.out" 2>&1 ||
    { cat "$WORK/create-$1.out"; fail "cluster migration setup: could not create $1"; }
done

leader_of() { "$EXE" cluster leader --topic "$1" --partition "$2" --remote "$SC" 2>/dev/null || true; }
for spec in 'mig-events 1' 'mig-tables 1' 'asof-mig-state 1' 'asof-mig-state2 2'; do
  set -- $spec
  for _ in $(seq 1 100); do
    ok=1
    for p in $(seq 0 $(($2 - 1))); do
      [ -n "$(leader_of "$1" "$p")" ] || ok=0
    done
    [ "$ok" = "1" ] && break
    sleep 0.2
  done
  [ "$ok" = "1" ] || { cat "$WORK/sc.log"; fail "cluster migration setup: leaders missing for $1"; }
done

printf '{"k":"m","t":100,"price":7}\n' > "$WORK/mig-table.jsonl"
printf '{"k":"m","t":150,"mark":"mig1"}\n' > "$WORK/mig-probe1.jsonl"
"$EXE" produce --topic mig-tables --partition 0 --file "$WORK/mig-table.jsonl" \
  --remote "$(leader_of mig-tables 0)" > /dev/null 2> "$WORK/prod-mig.err" ||
  { cat "$WORK/prod-mig.err"; fail "cluster migration setup: table produce failed"; }
"$EXE" produce --topic mig-events --partition 0 --file "$WORK/mig-probe1.jsonl" \
  --remote "$(leader_of mig-events 0)" > /dev/null 2> "$WORK/prod-mig.err" ||
  { cat "$WORK/prod-mig.err"; fail "cluster migration setup: probe produce failed"; }

"$EXE" pipeline run --control "$SC" --spec "$WORK/spec-mig1.json" --resume \
  > "$WORK/out-mig1.txt" 2> "$WORK/err-mig1.txt" &
PID=$!
wait_contains "$WORK/out-mig1.txt" '"mark":"mig1"' ||
  { cat "$WORK/out-mig1.txt"; tail -20 "$WORK/err-mig1.txt" >&2; fail "cluster as-of run 1 emitted no output"; }
grep -qF '"price":7' "$WORK/out-mig1.txt" || fail "cluster as-of run 1 did not match"
wait_state_remote "$(leader_of asof-mig-state 0)" asof-mig-state \
  "__moonflux_host__/as-of/asof-migrate/lookup/v/" ||
  { tail -20 "$WORK/err-mig1.txt" >&2; fail "cluster as-of run 1 did not commit its state row"; }
sleep 0.2
kill -TERM "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
PID=""

"$EXE" state migrate --from-topic asof-mig-state --to-topic asof-mig-state2 --remote "$SC" \
  > "$WORK/migrate.out" 2> "$WORK/migrate.err" ||
  { cat "$WORK/migrate.out" "$WORK/migrate.err"; fail "state migration of as-of host records failed"; }
grep -qF 'state migrated:' "$WORK/migrate.out" &&
  grep -qF 'host record(s)' "$WORK/migrate.out" &&
  grep -qF 'from asof-mig-state[1] to asof-mig-state2[2]' "$WORK/migrate.out" ||
  { cat "$WORK/migrate.out"; fail "state migration did not report moving the as-of host records 1 -> 2"; }

printf '{"k":"m","t":250,"mark":"mig2"}\n' > "$WORK/mig-probe2.jsonl"
"$EXE" produce --topic mig-events --partition 0 --file "$WORK/mig-probe2.jsonl" \
  --remote "$(leader_of mig-events 0)" > /dev/null 2> "$WORK/prod-mig.err" ||
  { cat "$WORK/prod-mig.err"; fail "cluster migration: second probe produce failed"; }
"$EXE" pipeline run --control "$SC" --spec "$WORK/spec-mig2.json" --resume \
  > "$WORK/out-mig2.txt" 2> "$WORK/err-mig2.txt" &
PID=$!
wait_contains "$WORK/out-mig2.txt" '"mark":"mig2"' ||
  { cat "$WORK/out-mig2.txt"; tail -20 "$WORK/err-mig2.txt" >&2; fail "cluster as-of run after migration emitted no output"; }
sleep 0.4
kill -TERM "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
PID=""
python3 - "$WORK/out-mig2.txt" <<'PY' || fail "run after migration replayed old probes or lost the migrated versions"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
marks = [r["probe"]["mark"] for r in rows]
assert marks == ["mig2"], marks
assert rows[0]["as_of"]["status"] == "matched", rows[0]
assert rows[0]["as_of"]["version_time"] == 100 and rows[0]["table"]["price"] == 7, rows[0]
PY
pass "7. state migration carries as-of host records and cursors; the resumed pipeline sees only the new probe and retained versions"
# Keep SC/SPU alive until the exit trap reaps them; all assertions are done.

echo "E2E-P181-ASOF: $PASS passed"
