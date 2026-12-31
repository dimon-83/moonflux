#!/bin/bash
# E2E-P108-RUNNER-LIMITS: runner passes child CPU / open-file / memory limits
# to the C spawn shim, which applies them in the forked task child before
# execv (never in the runner itself).
#
# A fake --cli script prints its inherited `ulimit` values; the gate checks
# CPU seconds and open files are the configured values (POSIX). The memory
# flag is wired through RLIMIT_AS/RLIMIT_DATA where the platform enforces it;
# on macOS the shell still prints unlimited, so this gate asserts only that
# the runner passed the configured memory value to the shim (stderr line).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p108.XXXXXX)"
PASS=0
PIDS=""
fail() { echo "E2E-P108-RUNNER-LIMITS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P108-RUNNER-LIMITS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done; rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/fake-cli.sh" <<'EOF'
#!/bin/sh
echo "CHILD cpu=$(ulimit -t) nofile=$(ulimit -n) mem=$(ulimit -v) data=$(ulimit -d)"
exit 0
EOF
chmod +x "$WORK/fake-cli.sh"
printf '{"x":1}\n' > "$WORK/in.jsonl"
cat > "$WORK/task.json" <<EOF
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"lim-task"},
 "spec":{"source":{"type":"file","path":"$WORK/in.jsonl"},"topic":{"name":"lim-topic"},"sink":{"type":"stdout"}}}
EOF
"$EXE" pipeline apply -f "$WORK/task.json" --data-dir "$WORK/d" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "setup: pipeline apply failed"; }

"$EXE" runner --data-dir "$WORK/d" --cli "$WORK/fake-cli.sh" \
  --max-child-cpu-seconds 7 --max-child-open-files 64 --max-child-memory-mb 256 \
  > "$WORK/out.txt" 2> "$WORK/err.txt" &
PIDS="$PIDS $!"
for _ in $(seq 1 80); do grep -q "CHILD " "$WORK/out.txt" 2>/dev/null && break; sleep 0.1; done
grep -q "CHILD cpu=7 nofile=64 " "$WORK/out.txt" ||
  { cat "$WORK/out.txt" >&2; cat "$WORK/err.txt" >&2; fail "1: task child did not inherit cpu=7 and nofile=64"; }
grep -q "task child limits: cpu=7s open_files=64 memory=256MB" "$WORK/err.txt" ||
  { cat "$WORK/err.txt" >&2; fail "1: runner did not announce the configured child limits"; }
pass "1. task child inherited RLIMIT_CPU=7s and RLIMIT_NOFILE=64; runner announced limits (memory wired to RLIMIT_AS/DATA where supported)"

if "$EXE" runner --data-dir "$WORK/d" --cli "$WORK/fake-cli.sh" \
  --max-child-cpu-seconds nope > "$WORK/bad.out" 2>&1; then
  fail "2: invalid --max-child-cpu-seconds was accepted"
fi
grep -q -- "--max-child-cpu-seconds expects a non-negative integer" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "2: invalid limit flag refusal lacks its reason"; }
pass "2. invalid child limit flag is refused by name"

echo "E2E-P108-RUNNER-LIMITS: $PASS passed"
