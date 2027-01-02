#!/bin/bash
# E2E-P176-TIMESERIES: std.timeseries (per-key event-time rate and EWMA over
# keyed state) — a time-series derivative/smoothing operator in moonflux terms:
#
#   keyed event stream -> keyfield -> timeseries(rate, ewma alpha/half-life)
#   -> original fields plus aliased columns
#
# The operator emits one record per input event and keeps per-key state across
# batches/runs. Covered:
#   1. known values: rate per second, alpha EWMA, half-life EWMA; negative
#      deltas are derivatives too; original fields are preserved
#   2. first sample, dt == 0, null and missing fields: null output and no state
#      update for that column, other columns still process; after a missing
#      sample the next numeric sample is measured from the last numeric sample
#   3. state persists across separate pipeline runs
#   4. out-of-order event time is refused by name, emits nothing, and commits
#      no state (a following run starts fresh)
#   5. non-numeric values, unusable timestamps and alias collisions are
#      refused by name with no output
#   6. invalid configs are rejected at init
#   7. state written under a different configuration is refused by name
#   8. iso8601 is the default time_format
#   9. fractional half-life weights: 2^(-x) for x = 0.5, 1.5, 2.5 and saturated
#      large x, anchored against Python's math.pow
#  10. guest structure (no imports, v1 + v3 exports) and manifest surface
#
# Builds and uses the wasm artifact directly; it does not depend on the
# embedded operator catalog.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p176.XXXXXX)"
PASS=0

fail() { echo "E2E-P176-TIMESERIES FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P176-TIMESERIES PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
# Work from a private copy of the CLI: other tasks may rebuild the shared
# artifact while this gate is running.
cp "$EXE" "$WORK/moonflux.exe" || fail "could not copy $EXE"
chmod +x "$WORK/moonflux.exe"
EXE="$WORK/moonflux.exe"

# Build an operator package directly and make its wasm artifact import-free.
# (This gate must not depend on scripts/build-operators.sh having been updated
# for the new package yet.)
ensure_operator() {
  local pkg="$1"
  moon build --target wasm "apps/$pkg" >> "$WORK/build.log" 2>&1 ||
    { tail -30 "$WORK/build.log" >&2; fail "could not build apps/$pkg"; }
  local wat="$ROOT/_build/wasm/debug/build/apps/$pkg/$pkg.wat"
  local wasm="$ROOT/_build/wasm/debug/build/apps/$pkg/$pkg.wasm"
  # The --output-wat pass can skip an existing .wat it considers current while
  # the binary build has just relinked a wasm that carries the WASI print
  # import. Removing the WAT forces a fresh WAT from the current module; the
  # sanitizer then rewrites the sibling wasm from it.
  rm -f "$wat"
  moon build --target wasm --output-wat "apps/$pkg" >> "$WORK/build.log" 2>&1 ||
    { tail -30 "$WORK/build.log" >&2; fail "could not emit WAT for apps/$pkg"; }
  [ -f "$wat" ] || fail "missing $wat"
  if grep -q 'wasi_snapshot_preview1' "$wat"; then
    python3 "$ROOT/tools/sanitize_operator_wat.py" "$wat" >> "$WORK/build.log" 2>&1 ||
      { tail -30 "$WORK/build.log" >&2; fail "could not sanitize $wat"; }
  fi
  if grep -Eq '^[[:space:]]*\(import ' "$wat"; then
    fail "apps/$pkg guest has an import section"
  fi
  [ -f "$wasm" ] || fail "missing $wasm"
}

wasm_is_import_free() {
  python3 - "$1" <<'PY'
import pathlib, sys
b = pathlib.Path(sys.argv[1]).read_bytes()
if b[:4] != b"\0asm":
    raise SystemExit(1)
i = 8
while i < len(b):
    sid = b[i]
    i += 1
    size = 0
    shift = 0
    while True:
        c = b[i]
        i += 1
        size |= (c & 0x7f) << shift
        shift += 7
        if not c & 0x80:
            break
    if sid == 2:
        raise SystemExit(1)
    i += size
PY
}

# Snapshot import-free copies of both guests. Concurrency with other builds of
# the shared _build tree can replace an artifact between sanitizing and use;
# retry the snapshot until the copied bytes themselves carry no import section.
mkdir -p "$WORK/operators"
KEYFIELD="$WORK/operators/operator-keyfield.wasm"
TS="$WORK/operators/operator-timeseries.wasm"
TS_WAT="$WORK/operators/operator-timeseries.wat"
SNAPSHOT_OK=no
for _ in 1 2 3 4 5; do
  ensure_operator operator-keyfield
  ensure_operator operator-timeseries
  cp "$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm" "$KEYFIELD" &&
    cp "$ROOT/_build/wasm/debug/build/apps/operator-timeseries/operator-timeseries.wasm" "$TS" &&
    cp "$ROOT/_build/wasm/debug/build/apps/operator-timeseries/operator-timeseries.wat" "$TS_WAT" ||
    continue
  if wasm_is_import_free "$KEYFIELD" && wasm_is_import_free "$TS" &&
    grep -Fq '(export "mf_op_state_apply"' "$TS_WAT" &&
    ! grep -Eq '^[[:space:]]*\(import ' "$TS_WAT"; then
    SNAPSHOT_OK=yes
    break
  fi
  sleep 0.5
done
[ "$SNAPSHOT_OK" = "yes" ] ||
  fail "could not snapshot import-free operator wasm artifacts (concurrent rebuild?)"

# write_spec <out> <pipeline name> <data file> <state topic> <config json file>
write_spec() {
  local out="$1" name="$2" data="$3" state="$4" cfg="$5"
  python3 - "$out" "$name" "$data" "$state" "$cfg" "$KEYFIELD" "$TS" <<'PY'
import json, sys
out, name, data, state, cfg_path, keyfield, ts = sys.argv[1:]
with open(cfg_path, encoding="utf-8") as f:
    config = json.load(f)
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": {"type": "file", "path": data},
        "topic": {"name": name + "-in"},
        "state": {"topic": state},
        "transforms": [
            {"type": "wasm", "module": keyfield, "config": {"field": "point"}},
            {"type": "wasm", "module": ts, "config": config},
        ],
        "sink": {"type": "stdout"},
    },
}
with open(out, "w", encoding="utf-8") as f:
    json.dump(spec, f)
PY
}

# expect_fail <label> <spec> <data dir> <stderr pattern> <out> <err>
expect_fail() {
  local label="$1" spec="$2" dir="$3" pattern="$4" out="$5" err="$6"
  if "$EXE" pipeline run --data-dir "$dir" --spec "$spec" > "$out" 2> "$err"; then
    fail "$label: pipeline unexpectedly succeeded"
  fi
  grep -Fq "$pattern" "$err" ||
    { tail -5 "$err" >&2; fail "$label: stderr does not name '$pattern'"; }
  [ ! -s "$out" ] || fail "$label: a failing batch still emitted records"
}

# ---------------------------------------------------------------------------
# Configs and shared datasets
# ---------------------------------------------------------------------------
cat > "$WORK/cfg-main.json" <<'EOF'
{"time_field":"ts","time_format":"epoch_ms","columns":[
  {"op":"rate","field":"counter","as":"rate_s"},
  {"op":"ewma","field":"temperature","alpha":0.2,"as":"ewma"},
  {"op":"ewma","field":"temperature","half_life_ms":1000,"as":"ewma_time"}
]}
EOF

cat > "$WORK/data-valid.jsonl" <<'EOF'
{"point":"z","ts":1000,"counter":1,"temperature":2}
EOF

# ---------------------------------------------------------------------------
# 1. known values: rate per second, alpha EWMA, half-life EWMA
# ---------------------------------------------------------------------------
cat > "$WORK/data-main.jsonl" <<'EOF'
{"point":"a","ts":0,"counter":100,"temperature":20}
{"point":"a","ts":1000,"counter":110,"temperature":30}
{"point":"a","ts":2000,"counter":130,"temperature":40}
{"point":"a","ts":4000,"counter":130,"temperature":50}
{"point":"a","ts":5000,"counter":120,"temperature":40}
EOF
write_spec "$WORK/spec-main.json" "p176-main" "$WORK/data-main.jsonl" \
  "p176-main-state" "$WORK/cfg-main.json"
"$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/spec-main.json" \
  > "$WORK/out-main.txt" 2> "$WORK/err-main.txt" ||
  { tail -5 "$WORK/err-main.txt" >&2; fail "1: timeseries pipeline failed"; }
python3 - "$WORK/out-main.txt" <<'PY' || fail "1: known rate/EWMA values are wrong"
import json, math, sys

rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]

def close(got, want):
    if want is None:
        return got is None
    if isinstance(want, (int, float)) and not isinstance(want, bool):
        return isinstance(got, (int, float)) and not isinstance(got, bool) and \
            math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-9)
    return got == want

def check_row(row, want):
    assert set(row) == set(want), f"field set differs: got {sorted(row)} want {sorted(want)}"
    for key, value in want.items():
        assert close(row[key], value), f"{key}: got {row[key]!r} want {value!r}"

# rate: (110-100)/1s = 10, (130-110)/1s = 20, (130-130)/2s = 0,
#       (120-130)/1s = -10 (negative derivatives are allowed).
# alpha EWMA: 0.2*v + 0.8*prev.
# half-life EWMA: weight 1 - 2^(-dt/1000ms); dt=1s -> 0.5, dt=2s -> 0.75.
expected = [
    {"point": "a", "ts": 0, "counter": 100, "temperature": 20,
     "rate_s": None, "ewma": 20.0, "ewma_time": 20.0},
    {"point": "a", "ts": 1000, "counter": 110, "temperature": 30,
     "rate_s": 10.0, "ewma": 22.0, "ewma_time": 25.0},
    {"point": "a", "ts": 2000, "counter": 130, "temperature": 40,
     "rate_s": 20.0, "ewma": 25.6, "ewma_time": 32.5},
    {"point": "a", "ts": 4000, "counter": 130, "temperature": 50,
     "rate_s": 0.0, "ewma": 30.48, "ewma_time": 45.625},
    {"point": "a", "ts": 5000, "counter": 120, "temperature": 40,
     "rate_s": -10.0, "ewma": 32.384, "ewma_time": 42.8125},
]
assert len(rows) == len(expected), f"got {len(rows)} rows, want {len(expected)}"
for i, (row, want) in enumerate(zip(rows, expected)):
    check_row(row, want)
PY
pass "1. rate (10/20/0/-10 per s), alpha EWMA (22/25.6/30.48/32.384) and half-life EWMA (25/32.5/45.625/42.8125) are correct; originals preserved"

# ---------------------------------------------------------------------------
# 2. first sample, dt == 0, null/missing fields
# ---------------------------------------------------------------------------
cat > "$WORK/data-gap.jsonl" <<'EOF'
{"point":"b","ts":1000,"counter":10,"temperature":10}
{"point":"b","ts":1000,"counter":20,"temperature":20}
{"point":"b","ts":2000,"counter":null,"temperature":null}
{"point":"b","ts":3000,"counter":30,"temperature":30}
{"point":"b","ts":4000,"temperature":40}
EOF
write_spec "$WORK/spec-gap.json" "p176-gap" "$WORK/data-gap.jsonl" \
  "p176-gap-state" "$WORK/cfg-main.json"
"$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/spec-gap.json" \
  > "$WORK/out-gap.txt" 2> "$WORK/err-gap.txt" ||
  { tail -5 "$WORK/err-gap.txt" >&2; fail "2: gap/null pipeline failed"; }
python3 - "$WORK/out-gap.txt" <<'PY' || fail "2: first-sample/null/zero-dt semantics are wrong"
import json, math, sys

rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]

def close(got, want):
    if want is None:
        return got is None
    if isinstance(want, (int, float)) and not isinstance(want, bool):
        return isinstance(got, (int, float)) and not isinstance(got, bool) and \
            math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-9)
    return got == want

def check_row(row, want):
    assert set(row) == set(want), f"field set differs: got {sorted(row)} want {sorted(want)}"
    for key, value in want.items():
        assert close(row[key], value), f"{key}: got {row[key]!r} want {value!r}"

# Row 1 (t=1000): first numeric sample -> rate null; both EWMAs initialize.
# Row 2 (t=1000): dt == 0 -> rate null (baseline moves 10->20); alpha updates
#                 per record (12); half-life dt == 0 leaves ewma unchanged (10).
# Row 3 (t=2000): null fields -> all columns null, no column state updated.
# Row 4 (t=3000): counter baseline is still t=1000/v=20 -> (30-20)/2s = 5;
#                 alpha 0.2*30+0.8*12 = 15.6; half-life dt=2s from t=1000 ->
#                 10 + 0.75*(30-10) = 25.
# Row 5 (t=4000): counter field missing -> rate null; alpha 20.48; half-life
#                 dt=1s from t=3000 -> 25 + 0.5*(40-25) = 32.5.
expected = [
    {"point": "b", "ts": 1000, "counter": 10, "temperature": 10,
     "rate_s": None, "ewma": 10.0, "ewma_time": 10.0},
    {"point": "b", "ts": 1000, "counter": 20, "temperature": 20,
     "rate_s": None, "ewma": 12.0, "ewma_time": 10.0},
    {"point": "b", "ts": 2000, "counter": None, "temperature": None,
     "rate_s": None, "ewma": None, "ewma_time": None},
    {"point": "b", "ts": 3000, "counter": 30, "temperature": 30,
     "rate_s": 5.0, "ewma": 15.6, "ewma_time": 25.0},
    {"point": "b", "ts": 4000, "temperature": 40,
     "rate_s": None, "ewma": 20.48, "ewma_time": 32.5},
]
assert len(rows) == len(expected), f"got {len(rows)} rows, want {len(expected)}"
for i, (row, want) in enumerate(zip(rows, expected)):
    check_row(row, want)
PY
pass "2. first-sample and zero-dt outputs are null / unchanged; null and missing fields emit null without touching that column's state while other columns still process"

# ---------------------------------------------------------------------------
# 3. state persists across separate pipeline runs
# ---------------------------------------------------------------------------
cat > "$WORK/data-persist1.jsonl" <<'EOF'
{"point":"c","ts":1000,"counter":100,"temperature":20}
{"point":"c","ts":2000,"counter":120,"temperature":30}
EOF
cat > "$WORK/data-persist2.jsonl" <<'EOF'
{"point":"c","ts":3000,"counter":150,"temperature":40}
{"point":"c","ts":4000,"counter":150,"temperature":30}
EOF
write_spec "$WORK/spec-persist1.json" "p176-persist" "$WORK/data-persist1.jsonl" \
  "p176-persist-state" "$WORK/cfg-main.json"
write_spec "$WORK/spec-persist2.json" "p176-persist" "$WORK/data-persist2.jsonl" \
  "p176-persist-state" "$WORK/cfg-main.json"
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/spec-persist1.json" \
  > "$WORK/out-persist1.txt" 2> "$WORK/err-persist1.txt" ||
  { tail -5 "$WORK/err-persist1.txt" >&2; fail "3: first persistent run failed"; }
"$EXE" pipeline run --data-dir "$WORK/d3" --spec "$WORK/spec-persist2.json" \
  > "$WORK/out-persist2.txt" 2> "$WORK/err-persist2.txt" ||
  { tail -5 "$WORK/err-persist2.txt" >&2; fail "3: second persistent run failed"; }
python3 - "$WORK/out-persist1.txt" "$WORK/out-persist2.txt" <<'PY' || fail "3: persisted timeseries state is wrong"
import json, math, sys

def rows_of(path):
    return [json.loads(l) for l in open(path, encoding="utf-8") if l.strip()]

def close(got, want):
    if want is None:
        return got is None
    if isinstance(want, (int, float)) and not isinstance(want, bool):
        return isinstance(got, (int, float)) and not isinstance(got, bool) and \
            math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-9)
    return got == want

def check_row(row, want):
    assert set(row) == set(want), f"field set differs: got {sorted(row)} want {sorted(want)}"
    for key, value in want.items():
        assert close(row[key], value), f"{key}: got {row[key]!r} want {value!r}"

run1 = rows_of(sys.argv[1])
run2 = rows_of(sys.argv[2])
assert len(run1) == 2, run1
assert len(run2) == 2, run2
check_row(run1[1], {"point": "c", "ts": 2000, "counter": 120,
                    "temperature": 30, "rate_s": 20.0, "ewma": 22.0,
                    "ewma_time": 25.0})
# Run 2 continues from the persisted baselines/EWMAs and persisted timestamp:
#   rate: (150-120)/1s = 30, then (150-150)/1s = 0
#   alpha: 0.2*40+0.8*22 = 25.6, then 0.2*30+0.8*25.6 = 26.48
#   half-life: dt=1s, 25+0.5*(40-25) = 32.5, then 32.5+0.5*(30-32.5) = 31.25
check_row(run2[0], {"point": "c", "ts": 3000, "counter": 150,
                    "temperature": 40, "rate_s": 30.0, "ewma": 25.6,
                    "ewma_time": 32.5})
check_row(run2[1], {"point": "c", "ts": 4000, "counter": 150,
                    "temperature": 30, "rate_s": 0.0, "ewma": 26.48,
                    "ewma_time": 31.25})
PY
pass "3. state (global last timestamp, rate baselines, alpha and half-life EWMAs) persisted across separate pipeline runs"

# ---------------------------------------------------------------------------
# 4. out-of-order event time: refused by name, nothing emitted, no state
# ---------------------------------------------------------------------------
cat > "$WORK/data-ooo.jsonl" <<'EOF'
{"point":"d","ts":2000,"counter":10,"temperature":10}
{"point":"d","ts":1000,"counter":20,"temperature":20}
EOF
write_spec "$WORK/spec-ooo.json" "p176-ooo" "$WORK/data-ooo.jsonl" \
  "p176-ooo-state" "$WORK/cfg-main.json"
expect_fail "4" "$WORK/spec-ooo.json" "$WORK/d4" "out-of-order" \
  "$WORK/out-ooo.txt" "$WORK/err-ooo.txt"
grep -Fq "earlier than 2000" "$WORK/err-ooo.txt" ||
  { tail -5 "$WORK/err-ooo.txt" >&2; fail "4: refusal does not name the ordering conflict"; }

cat > "$WORK/data-ooo-after.jsonl" <<'EOF'
{"point":"d","ts":2500,"counter":20,"temperature":20}
EOF
write_spec "$WORK/spec-ooo-after.json" "p176-ooo" "$WORK/data-ooo-after.jsonl" \
  "p176-ooo-state" "$WORK/cfg-main.json"
"$EXE" pipeline run --data-dir "$WORK/d4" --spec "$WORK/spec-ooo-after.json" \
  > "$WORK/out-ooo-after.txt" 2> "$WORK/err-ooo-after.txt" ||
  { tail -5 "$WORK/err-ooo-after.txt" >&2; fail "4: run after refused batch failed"; }
python3 - "$WORK/out-ooo-after.txt" <<'PY' || fail "4: refused out-of-order batch committed state"
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 1, rows
row = rows[0]
assert row["rate_s"] is None, row
assert row["ewma"] == 20, row
assert row["ewma_time"] == 20, row
PY
pass "4. out-of-order record refused by name with no output, and the failed batch committed no state (next run starts with a fresh baseline)"

# ---------------------------------------------------------------------------
# 5. runtime input refusals: non-numeric, unusable timestamp, alias collision
# ---------------------------------------------------------------------------
cat > "$WORK/data-nonnumeric.jsonl" <<'EOF'
{"point":"e","ts":1000,"counter":"ten","temperature":20}
EOF
write_spec "$WORK/spec-nonnumeric.json" "p176-nonnumeric" \
  "$WORK/data-nonnumeric.jsonl" "p176-nonnumeric-state" "$WORK/cfg-main.json"
expect_fail "5a" "$WORK/spec-nonnumeric.json" "$WORK/d5a" \
  "must be numeric or null" "$WORK/out-nonnumeric.txt" "$WORK/err-nonnumeric.txt"
grep -Fq "column 'rate_s'" "$WORK/err-nonnumeric.txt" ||
  { tail -5 "$WORK/err-nonnumeric.txt" >&2; fail "5a: refusal does not name the column"; }
grep -Fq "field 'counter'" "$WORK/err-nonnumeric.txt" ||
  { tail -5 "$WORK/err-nonnumeric.txt" >&2; fail "5a: refusal does not name the field"; }

cat > "$WORK/data-notime.jsonl" <<'EOF'
{"point":"e","counter":10,"temperature":20}
EOF
write_spec "$WORK/spec-notime.json" "p176-notime" "$WORK/data-notime.jsonl" \
  "p176-notime-state" "$WORK/cfg-main.json"
expect_fail "5b" "$WORK/spec-notime.json" "$WORK/d5b" "usable as epoch_ms" \
  "$WORK/out-notime.txt" "$WORK/err-notime.txt"

cat > "$WORK/data-alias.jsonl" <<'EOF'
{"point":"e","ts":1000,"counter":10,"temperature":20,"rate_s":1}
EOF
write_spec "$WORK/spec-alias.json" "p176-alias" "$WORK/data-alias.jsonl" \
  "p176-alias-state" "$WORK/cfg-main.json"
expect_fail "5c" "$WORK/spec-alias.json" "$WORK/d5c" \
  "collides with an existing field" "$WORK/out-alias.txt" "$WORK/err-alias.txt"
pass "5. non-numeric field, missing/unusable timestamp and alias collision are refused by name with no output"

# ---------------------------------------------------------------------------
# 6. invalid configs are rejected at init
# ---------------------------------------------------------------------------
bad_configs=(
  '{}'
  '{"time_field":"ts","time_format":"epoch_ms"}'
  '{"time_field":"","time_format":"epoch_ms","columns":[{"op":"rate","field":"counter","as":"r"}]}'
  '{"time_field":"ts","time_format":"unix_ms","columns":[{"op":"rate","field":"counter","as":"r"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":"x"}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"delta","field":"counter","as":"r"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"rate","as":"r"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"rate","field":"counter","alpha":0.2,"as":"r"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"rate","field":"counter","as":"r"},{"op":"rate","field":"temperature","as":"r"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"ewma","field":"temperature","as":"e"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"ewma","field":"temperature","alpha":0.2,"half_life_ms":1000,"as":"e"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"ewma","field":"temperature","alpha":0,"as":"e"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"ewma","field":"temperature","alpha":1.5,"as":"e"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"ewma","field":"temperature","half_life_ms":0,"as":"e"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"rate","field":"counter","as":"bad-alias"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"ewma","field":"temperature","alpha":0.2,"bogus":1,"as":"e"}]}'
  '{"time_field":"ts","time_format":"epoch_ms","columns":[{"op":"rate","field":"counter","as":"r"}],"unexpected":true}'
)
i=0
for cfg in "${bad_configs[@]}"; do
  i=$((i + 1))
  printf '%s\n' "$cfg" > "$WORK/badcfg-$i.json"
  write_spec "$WORK/spec-bad-$i.json" "p176-bad-$i" "$WORK/data-valid.jsonl" \
    "p176-bad-$i-state" "$WORK/badcfg-$i.json"
  expect_fail "6.$i" "$WORK/spec-bad-$i.json" "$WORK/d6-$i" \
    "operator rejected its config" "$WORK/out-bad-$i.txt" "$WORK/err-bad-$i.txt"
done
pass "6. all $i invalid configs (missing/invalid time_field/time_format, bad columns/ops/aliases, duplicate aliases, EWMA alpha/half-life shape/range, unknown keys) rejected at init"

# ---------------------------------------------------------------------------
# 7. state from a different configuration is refused by name
# ---------------------------------------------------------------------------
python3 - "$WORK/cfg-main.json" "$WORK/cfg-mismatch.json" <<'PY'
import json, sys
cfg = json.load(open(sys.argv[1], encoding="utf-8"))
cfg["columns"][1]["alpha"] = 0.5
with open(sys.argv[2], "w", encoding="utf-8") as f:
    json.dump(cfg, f)
PY
cat > "$WORK/data-mismatch.jsonl" <<'EOF'
{"point":"c","ts":5000,"counter":180,"temperature":40}
EOF
write_spec "$WORK/spec-mismatch.json" "p176-persist" \
  "$WORK/data-mismatch.jsonl" "p176-persist-state" "$WORK/cfg-mismatch.json"
expect_fail "7" "$WORK/spec-mismatch.json" "$WORK/d3" \
  "written for a different configuration" "$WORK/out-mismatch.txt" "$WORK/err-mismatch.txt"
pass "7. state written under a different timeseries configuration is refused by name with no output"

# ---------------------------------------------------------------------------
# 8. iso8601 is the default time_format
# ---------------------------------------------------------------------------
cat > "$WORK/cfg-iso.json" <<'EOF'
{"time_field":"ts","columns":[
  {"op":"rate","field":"counter","as":"rate_s"},
  {"op":"ewma","field":"temperature","half_life_ms":1000,"as":"ewma_time"}
]}
EOF
cat > "$WORK/data-iso.jsonl" <<'EOF'
{"point":"f","ts":"2024-01-01T00:00:00Z","counter":0,"temperature":10}
{"point":"f","ts":"2024-01-01T00:00:01Z","counter":10,"temperature":20}
{"point":"f","ts":"2024-01-01T00:00:03Z","counter":40,"temperature":30}
EOF
write_spec "$WORK/spec-iso.json" "p176-iso" "$WORK/data-iso.jsonl" \
  "p176-iso-state" "$WORK/cfg-iso.json"
"$EXE" pipeline run --data-dir "$WORK/d8" --spec "$WORK/spec-iso.json" \
  > "$WORK/out-iso.txt" 2> "$WORK/err-iso.txt" ||
  { tail -5 "$WORK/err-iso.txt" >&2; fail "8: iso8601 pipeline failed"; }
python3 - "$WORK/out-iso.txt" <<'PY' || fail "8: iso8601 default time_format results are wrong"
import json, math, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 3, rows
def close(got, want):
    return got is not None and math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-9)
assert rows[0]["rate_s"] is None and close(rows[0]["ewma_time"], 10.0), rows[0]
assert close(rows[1]["rate_s"], 10.0) and close(rows[1]["ewma_time"], 15.0), rows[1]
assert close(rows[2]["rate_s"], 15.0) and close(rows[2]["ewma_time"], 26.25), rows[2]
PY
pass "8. iso8601 is the default time_format: ISO timestamps drive the same rate and half-life EWMA math"

# ---------------------------------------------------------------------------
# 9. fractional half-life weights (2^(-x) without platform math imports)
# ---------------------------------------------------------------------------
cat > "$WORK/cfg-half.json" <<'EOF'
{"time_field":"ts","time_format":"epoch_ms","columns":[
  {"op":"ewma","field":"temperature","half_life_ms":1000,"as":"ewma_time"}
]}
EOF
cat > "$WORK/data-half.jsonl" <<'EOF'
{"point":"g","ts":0,"temperature":10}
{"point":"g","ts":500,"temperature":20}
{"point":"g","ts":2000,"temperature":30}
{"point":"g","ts":4500,"temperature":40}
{"point":"g","ts":604500,"temperature":50}
EOF
write_spec "$WORK/spec-half.json" "p176-half" "$WORK/data-half.jsonl" \
  "p176-half-state" "$WORK/cfg-half.json"
"$EXE" pipeline run --data-dir "$WORK/d9" --spec "$WORK/spec-half.json" \
  > "$WORK/out-half.txt" 2> "$WORK/err-half.txt" ||
  { tail -5 "$WORK/err-half.txt" >&2; fail "9: fractional half-life pipeline failed"; }
python3 - "$WORK/out-half.txt" <<'PY' || fail "9: fractional half-life weights are wrong"
import json, math, sys

rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
assert len(rows) == 5, rows

# External anchor: Python's own math.pow recurrence, with the same dt rule
# (dt from the column's previous numeric sample; dt == 0 keeps the EWMA).
values = [10.0, 20.0, 30.0, 40.0, 50.0]
times = [0, 500, 2000, 4500, 604500]
expected = []
ewma = None
prev_t = None
for ts, value in zip(times, values):
    if ewma is None:
        ewma = value
    else:
        weight = 1.0 - math.pow(2.0, -float(ts - prev_t) / 1000.0)
        ewma = ewma + weight * (value - ewma)
    prev_t = ts
    expected.append(ewma)

for i, (row, want) in enumerate(zip(rows, expected)):
    assert set(row) == {"point", "ts", "temperature", "ewma_time"}, row
    got = row["ewma_time"]
    assert got is not None and math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-9), \
        f"row {i}: got {got!r} want {want!r}"
# x >= 60: 2^-60 is below half an ulp of 1, so the weight is 1 and the EWMA
# lands exactly on the new value.
assert rows[4]["ewma_time"] == 50.0, rows[4]
PY
pass "9. fractional half-life weights 2^(-0.5/1.5/2.5) match Python math.pow and large x saturates to the new value"

# ---------------------------------------------------------------------------
# 10. guest structure and manifest surface
# ---------------------------------------------------------------------------
for sym in mf_op_abi_version mf_op_alloc_input mf_op_init mf_op_process \
  mf_op_output_len mf_op_last_status mf_op_last_error \
  mf_op_state_abi_version mf_op_state_apply; do
  grep -Fq "(export \"$sym\"" "$TS_WAT" || fail "10: operator wasm is missing export $sym"
done
if grep -Eq '^[[:space:]]*\(import ' "$TS_WAT"; then
  fail "10: operator wasm has an import section"
fi
python3 - "$ROOT/apps/operator-timeseries/operator.json" <<'PY' || fail "10: operator manifest is wrong"
import json, sys
m = json.load(open(sys.argv[1], encoding="utf-8"))
assert m["id"] == "std.timeseries", m
assert m["version"] == "1.0.0", m
assert m["abi"] == 3, m
assert m["category"] == "temporal", m
assert m["status"] == "stable", m
assert m["emits"] == "every-record", m
assert m["deterministic"] is True, m
assert m["state"] == {"keyed": True, "encodingVersion": 1, "ttl": True}, m
assert m["package"] == "apps/operator-timeseries", m
assert m["artifact"] == "operator-timeseries.wasm", m
summary = m["summary"].lower()
assert "rate" in summary and "ewma" in summary, m["summary"]
assert "alpha" in summary and "half-life" in summary, m["summary"]
PY
pass "10. guest has no imports and exports the v1 + v3 ABI; manifest is std.timeseries 1.0.0 abi 3 temporal stable every-record"

echo "E2E-P176-TIMESERIES: $PASS passed"
