#!/bin/bash
# E2E-P165-FILE-SINK: pipeline sink type "file" appends each record's value as
# one line. The parent directory is created on demand; a second run appends
# rather than truncates. The sink is local to the pipeline process (not a
# replicated topic).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p165.XXXXXX)"
PASS=0
PIDS=""
fail() { echo "E2E-P165-FILE-SINK FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P165-FILE-SINK PASS: $*"; PASS=$((PASS + 1)); }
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

write_spec() { # file source, spec path, name
  cat > "$2" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"$3"},
 "spec":{"source":{"type":"file","path":"$1"},"topic":{"name":"$3-in"},
 "transforms":[],"sink":{"type":"file","path":"$WORK/out/nested/result.txt"}}}
EOF
}
mkdir -p "$WORK/d"
printf 'alpha\nbeta\ngamma\n' > "$WORK/in1.txt"
write_spec "$WORK/in1.txt" "$WORK/one.json" file-one
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/one.json" \
  > "$WORK/one.out" 2> "$WORK/one.err" ||
  { cat "$WORK/one.err"; fail "1: pipeline run with file sink failed"; }
[ -f "$WORK/out/nested/result.txt" ] ||
  { cat "$WORK/one.err"; fail "1: file sink did not create the nested output file"; }
cmp -s "$WORK/in1.txt" "$WORK/out/nested/result.txt" ||
  { diff -u "$WORK/in1.txt" "$WORK/out/nested/result.txt" >&2 || true; fail "1: file sink output differs from the three input values"; }
pass "1. file sink created its parent directory and wrote one value per line"

printf 'delta\n' > "$WORK/in2.txt"
write_spec "$WORK/in2.txt" "$WORK/two.json" file-two
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/two.json" \
  > "$WORK/two.out" 2> "$WORK/two.err" ||
  { cat "$WORK/two.err"; fail "2: second pipeline run with file sink failed"; }
cat "$WORK/in1.txt" "$WORK/in2.txt" > "$WORK/expected.txt"
cmp -s "$WORK/expected.txt" "$WORK/out/nested/result.txt" ||
  { diff -u "$WORK/expected.txt" "$WORK/out/nested/result.txt" >&2 || true; fail "2: second run did not append (or changed earlier bytes)"; }
pass "2. a second run appended to the file without truncating earlier content"

echo "E2E-P165-FILE-SINK: $PASS passed"
