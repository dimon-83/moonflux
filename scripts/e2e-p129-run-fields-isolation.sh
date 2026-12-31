#!/bin/bash
# E2E-P129-RUN-FIELDS-ISOLATION: the run table's host placement fields are not
# part of the tenant view. A tenant-bound reader sees its rows with address and
# data_dir blanked; the unscoped global root sees the full record.
#
#   1. on SC: report acme/legacy/global runs (the acme run through the
#      acme-bound root, the legacy one through a no-prefix tenant). Decode
#      CMD_RUN_LIST with the independent probe: the global root sees all three
#      full records, the acme root sees only its prefixed row, the no-prefix
#      tenant and alice see their permitted rows with address/data_dir empty.
#      `run list --wide` shows the same split.
#   2. on standalone serve: the same report/decode/wide checks.
#   3. a one-shot run's run-start event no longer writes the host data_dir;
#      it keeps revision and source, and the run-log topic is still usable.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/mfs_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p129.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P129-RUN-FIELDS-ISOLATION FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P129-RUN-FIELDS-ISOLATION PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
[ -f "$PROBE" ] || { echo "missing $PROBE" >&2; exit 1; }

cat > "$WORK/auth.json" <<'JSON'
{"tenants":{"acme":{"topic_prefix":"acme-","group_prefix":"acme-g-","run_prefix":"acme-"},
            "legacy":{}},
 "credentials":[
  {"name":"rootacme","token":"root-acme-secret-1","role":"root","tenant":"acme"},
  {"name":"rootlegacy","token":"root-legacy-secret","role":"root","tenant":"legacy"},
  {"name":"globalroot","token":"root-global-123456","role":"root"},
  {"name":"alice","token":"alice-rw-secret-1","role":"read-write","tenant":"acme"}
 ]}
JSON
ROOTACME="root-acme-secret-1"
ROOTLEGACY="root-legacy-secret"
GLOBAL="root-global-123456"
ALICE="alice-rw-secret-1"

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
report_run() { # remote token id task addr data-dir
  python3 "$PROBE" "$1" --cmd 38 --token "$2" \
    --payload "run:$3|$4|1|$5|4321|$6|3|0" > "$WORK/report.out" 2>&1
}
list_runs() { # remote token
  python3 "$PROBE" "$1" --cmd 39 --token "$2" --decode runs \
    > "$WORK/runs.json" 2>&1
}
assert_rows() { # label file required-python-expression
  python3 - "$2" "$3" <<'PY' || { cat "$2" >&2; fail "$1: run-list assertion failed"; }
import json, sys
rows = json.load(open(sys.argv[1], encoding="utf-8"))
exec(sys.argv[2])
PY
}

check_coordinator() { # remote label
  local R="$1" LABEL="$2"
  report_run "$R" "$ROOTACME" acme-r1 acme-task "127.0.0.1:19101" "/srv/acme/r1" ||
    { cat "$WORK/report.out" >&2; fail "$LABEL: acme-bound root could not report acme-r1"; }
  report_run "$R" "$ROOTLEGACY" legacy-r1 legacy-task "127.0.0.1:19102" "/srv/legacy/r1" ||
    { cat "$WORK/report.out" >&2; fail "$LABEL: no-prefix tenant could not report legacy-r1"; }
  report_run "$R" "$GLOBAL" global-r1 global-task "127.0.0.1:19103" "/srv/global/r1" ||
    { cat "$WORK/report.out" >&2; fail "$LABEL: global root could not report global-r1"; }

  list_runs "$R" "$GLOBAL" ||
    { cat "$WORK/runs.json" >&2; fail "$LABEL: global root could not decode the run table"; }
  assert_rows "$LABEL global" "$WORK/runs.json" '
ids = {r["id"] for r in rows}
assert ids == {"acme-r1", "legacy-r1", "global-r1"}, ids
by = {r["id"]: r for r in rows}
assert by["acme-r1"]["address"] == "127.0.0.1:19101", by["acme-r1"]
assert by["acme-r1"]["data_dir"] == "/srv/acme/r1", by["acme-r1"]
assert by["legacy-r1"]["address"] == "127.0.0.1:19102", by["legacy-r1"]
assert by["legacy-r1"]["data_dir"] == "/srv/legacy/r1", by["legacy-r1"]
assert by["global-r1"]["address"] == "127.0.0.1:19103", by["legacy-r1"]
assert by["global-r1"]["data_dir"] == "/srv/global/r1", by["global-r1"]
'
  list_runs "$R" "$ROOTACME" ||
    { cat "$WORK/runs.json" >&2; fail "$LABEL: acme-bound root could not decode the run table"; }
  assert_rows "$LABEL acme" "$WORK/runs.json" '
assert [r["id"] for r in rows] == ["acme-r1"], rows
assert rows[0]["address"] == "", rows[0]
assert rows[0]["data_dir"] == "", rows[0]
assert rows[0]["pid"] == 4321 and rows[0]["progress"] == 3, rows[0]
'
  list_runs "$R" "$ROOTLEGACY" ||
    { cat "$WORK/runs.json" >&2; fail "$LABEL: no-prefix tenant could not decode the run table"; }
  assert_rows "$LABEL legacy" "$WORK/runs.json" '
assert {r["id"] for r in rows} == {"acme-r1", "legacy-r1", "global-r1"}, rows
for r in rows:
    assert r["address"] == "" and r["data_dir"] == "", r
'
  list_runs "$R" "$ALICE" ||
    { cat "$WORK/runs.json" >&2; fail "$LABEL: alice could not decode the run table"; }
  assert_rows "$LABEL alice" "$WORK/runs.json" '
assert [r["id"] for r in rows] == ["acme-r1"], rows
assert rows[0]["address"] == "" and rows[0]["data_dir"] == "", rows[0]
'

  local WIDE
  WIDE="$("$EXE" run list --remote "$R" --token "$GLOBAL" --wide 2>/dev/null)"
  printf '%s\n' "$WIDE" | grep -q "address=127.0.0.1:19101" &&
    printf '%s\n' "$WIDE" | grep -q "data_dir=/srv/acme/r1" ||
    { printf '%s\n' "$WIDE" >&2; fail "$LABEL: the global root's --wide view did not show placement fields"; }
  WIDE="$("$EXE" run list --remote "$R" --token "$ROOTACME" --wide 2>/dev/null)"
  printf '%s\n' "$WIDE" | grep -q "acme-r1" &&
    printf '%s\n' "$WIDE" | grep -q $'address=\tdata_dir=' ||
    { printf '%s\n' "$WIDE" >&2; fail "$LABEL: the tenant-bound --wide view was not blanked"; }
  printf '%s\n' "$WIDE" | grep -q "127.0.0.1:19101" &&
    fail "$LABEL: the tenant-bound --wide view leaked the host address"
  printf '%s\n' "$WIDE" | grep -q "/srv/acme/r1" &&
    fail "$LABEL: the tenant-bound --wide view leaked the host data_dir"
}

# ---- 1. SC ---------------------------------------------------------------
mkdir -p "$WORK/sc"
cp "$WORK/auth.json" "$WORK/sc/auth.json"
"$EXE" sc --listen 127.0.0.1:0 --data-dir "$WORK/sc" \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log" >&2; fail "1: sc did not start"; }
SCPORT="$(grep "moonflux sc listening" "$WORK/sc.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$SCPORT" ] || { cat "$WORK/sc.log" >&2; fail "1: could not parse the sc port"; }
SC="127.0.0.1:$SCPORT"
check_coordinator "$SC" "1"
pass "1. SC run decode: global root sees host fields, tenant-bound readers see their rows with them blanked"

# ---- 2. standalone serve -------------------------------------------------
mkdir -p "$WORK/serve"
cp "$WORK/auth.json" "$WORK/serve/auth.json"
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/serve" \
  > "$WORK/serve.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.log" >&2; fail "2: serve did not start"; }
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log" >&2; fail "2: could not parse the serve port"; }
check_coordinator "127.0.0.1:$PORT" "2"
pass "2. standalone serve applies the same run-row redaction"

# ---- 3. the run-start event no longer carries the host path ---------------
D="$WORK/runlog"
mkdir -p "$D"
printf 'alpha\nbeta\n' > "$WORK/in.txt"
cat > "$WORK/one.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"one-shot"},
 "spec":{"source":{"type":"file","path":"$WORK/in.txt"},"topic":{"name":"redact-in"},
  "transforms":[],"sink":{"type":"stdout"}}}
JSON
"$EXE" pipeline run --data-dir "$D" --spec "$WORK/one.json" \
  --control "$SC" --token "$GLOBAL" > "$WORK/one.out" 2> "$WORK/one.err" ||
  { cat "$WORK/one.err" >&2; fail "3: the one-shot run failed"; }
"$EXE" consume --topic one-shot.run-log --from 0 --data-dir "$D" \
  > "$WORK/log.txt" 2> "$WORK/log.err" ||
  { cat "$WORK/log.err" >&2; fail "3: the run-log topic was not readable"; }
grep -q $'\trun-start\t' "$WORK/log.txt" ||
  { cat "$WORK/log.txt" >&2; fail "3: the run log no longer holds a run-start event"; }
! grep -q 'data_dir' "$WORK/log.txt" ||
  { cat "$WORK/log.txt" >&2; fail "3: the run-start event still exposes a data_dir field"; }
! grep -q "$D" "$WORK/log.txt" ||
  { cat "$WORK/log.txt" >&2; fail "3: the run log leaked the host data_dir path"; }
grep -q '"source":"file"' "$WORK/log.txt" &&
  grep -q '"revision":0' "$WORK/log.txt" ||
  { cat "$WORK/log.txt" >&2; fail "3: removing data_dir dropped the run-start context"; }
pass "3. run-start keeps revision/source but no longer carries the host data_dir"

echo "E2E-P129-RUN-FIELDS-ISOLATION: $PASS passed"
