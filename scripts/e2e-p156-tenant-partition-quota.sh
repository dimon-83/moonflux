#!/bin/bash
# E2E-P156-TENANT-PARTITION-QUOTA: auth.json tenant max_partitions caps the
# total partitions across declared topics matching its topic_prefix. Topic
# create and topic alter are both checked; deleting a topic releases capacity.
#
#   1. SC: acme has topic_prefix acme- and max_partitions 3. acme-a (2) is
#      created; acme-b (2) is refused code 10 naming the quota and audited;
#      acme-b (1) fits; topic alter acme-a to 3 would make 4 and is refused;
#      deleting acme-b frees one, then the same alter succeeds. rootbeta's
#      prefix and the global root are unaffected.
#   2. standalone serve repeats create and alter enforcement.
#   3. max_partitions without a topic_prefix is refused at SC startup.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p156.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P156_SC_PORT:-19825}"
GLOBAL="root-global-123456"
ROOTACME="root-acme-secret-1"
ROOTBETA="root-beta-secret-1"

fail() { echo "E2E-P156-TENANT-PARTITION-QUOTA FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P156-TENANT-PARTITION-QUOTA PASS: $*"; PASS=$((PASS + 1)); }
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

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
topic_create() { # remote token name partitions
  "$EXE" topic create --name "$3" --partitions "$4" --replication-factor 1 \
    --remote "$1" --token "$2" > "$WORK/create.out" 2>&1
}
topic_alter() { # remote token name partitions
  "$EXE" topic alter --name "$3" --partitions "$4" \
    --remote "$1" --token "$2" > "$WORK/alter.out" 2>&1
}
topic_delete() { # remote token name
  "$EXE" topic delete --name "$3" --remote "$1" --token "$2" \
    > "$WORK/delete.out" 2>&1
}

if lsof -i ":$SC_PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $SC_PORT is already in use; stop the process that owns it"
fi
SC="127.0.0.1:$SC_PORT"
cat > "$WORK/auth.json" <<'JSON'
{"tenants":{
   "acme":{"topic_prefix":"acme-","max_partitions":3},
   "beta":{"topic_prefix":"beta-"}
 },
 "credentials":[
   {"name":"root","token":"root-global-123456","role":"root"},
   {"name":"rootacme","token":"root-acme-secret-1","role":"root","tenant":"acme"},
   {"name":"rootbeta","token":"root-beta-secret-1","role":"root","tenant":"beta"}
 ]}
JSON

# ---- 1. SC ----------------------------------------------------------------
mkdir -p "$WORK/sc"
cp "$WORK/auth.json" "$WORK/sc/auth.json"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "1: sc did not start"; }
topic_create "$SC" "$ROOTACME" acme-a 2 ||
  { cat "$WORK/create.out"; fail "1: acme could not create acme-a with two partitions"; }
if topic_create "$SC" "$ROOTACME" acme-b 2; then
  cat "$WORK/create.out" >&2
  fail "1: acme created two more partitions beyond max_partitions=3"
fi
grep -Eq 'code[ =]10' "$WORK/create.out" &&
  grep -q "tenant acme partition quota reached (max_partitions=3)" "$WORK/create.out" ||
  { cat "$WORK/create.out" >&2; fail "1: the second two-partition topic was not refused by partition quota"; }
grep -q 'tenant acme partition quota reached (max_partitions=3)' "$WORK/sc/audit.log" ||
  { [ -f "$WORK/sc/audit.log" ] && cat "$WORK/sc/audit.log" >&2; fail "1: the partition-quota denial was not audited"; }
topic_create "$SC" "$ROOTACME" acme-b 1 ||
  { cat "$WORK/create.out"; fail "1: the one-partition acme-b that exactly fits the quota was refused"; }
if topic_alter "$SC" "$ROOTACME" acme-a 3; then
  cat "$WORK/alter.out" >&2
  fail "1: topic alter crossed max_partitions=3"
fi
grep -Eq 'code[ =]10' "$WORK/alter.out" &&
  grep -q "tenant acme partition quota reached (max_partitions=3)" "$WORK/alter.out" &&
  grep -q "4 would exceed it" "$WORK/alter.out" ||
  { cat "$WORK/alter.out" >&2; fail "1: the disallowed alter was not refused by partition quota"; }
topic_delete "$SC" "$ROOTACME" acme-b ||
  { cat "$WORK/delete.out"; fail "1: acme could not delete acme-b"; }
topic_alter "$SC" "$ROOTACME" acme-a 3 ||
  { cat "$WORK/alter.out"; fail "1: deleting acme-b did not release partition capacity for the alter"; }
topic_create "$SC" "$ROOTBETA" beta-a 4 ||
  { cat "$WORK/create.out"; fail "1: beta's prefix was blocked by acme's quota"; }
topic_create "$SC" "$GLOBAL" acme-global 4 ||
  { cat "$WORK/create.out"; fail "1: the global root was capped by acme's quota"; }
pass "1. acme's 3-partition quota refuses over-limit create and alter by code 10 + audit; exact fit works; deleting a topic frees capacity; beta and global root unaffected"

# ---- 2. standalone serve ---------------------------------------------------
mkdir -p "$WORK/serve"
cp "$WORK/auth.json" "$WORK/serve/auth.json"
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/serve" > "$WORK/serve.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.log"; fail "2: serve did not start"; }
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log"; fail "2: could not parse the serve port"; }
R="127.0.0.1:$PORT"
topic_create "$R" "$ROOTACME" acme-s 2 ||
  { cat "$WORK/create.out"; fail "2: serve refused acme-s with two partitions"; }
if topic_create "$R" "$ROOTACME" acme-t 2; then
  cat "$WORK/create.out" >&2
  fail "2: serve accepted a create over max_partitions=3"
fi
grep -Eq 'code[ =]10' "$WORK/create.out" &&
  grep -q "tenant acme partition quota reached (max_partitions=3)" "$WORK/create.out" ||
  { cat "$WORK/create.out" >&2; fail "2: serve's partition quota refusal was not by name"; }
topic_create "$R" "$ROOTACME" acme-t 1 ||
  { cat "$WORK/create.out"; fail "2: serve refused the exact-fit acme-t"; }
if topic_alter "$R" "$ROOTACME" acme-s 3; then
  cat "$WORK/alter.out" >&2
  fail "2: serve accepted an alter over max_partitions=3"
fi
grep -Eq 'code[ =]10' "$WORK/alter.out" &&
  grep -q "4 would exceed it" "$WORK/alter.out" ||
  { cat "$WORK/alter.out" >&2; fail "2: serve's alter refusal was not by partition quota"; }
grep -q 'tenant acme partition quota reached (max_partitions=3)' "$WORK/serve/audit.log" ||
  { [ -f "$WORK/serve/audit.log" ] && cat "$WORK/serve/audit.log" >&2; fail "2: serve did not audit the partition quota denial"; }
pass "2. standalone serve enforces max_partitions on create and topic alter, refusing over-limit changes by name with audit"

# ---- 3. startup validation -------------------------------------------------
mkdir -p "$WORK/bad"
cat > "$WORK/bad/auth.json" <<'JSON'
{"tenants":{"acme":{"max_partitions":2}},"credentials":[]}
JSON
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad" > "$WORK/bad.out" 2>&1; then
  cat "$WORK/bad.out" >&2
  fail "3: max_partitions without topic_prefix was accepted"
fi
grep -q "max_partitions requires a non-empty topic_prefix" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: max_partitions without topic_prefix was not refused by name"; }
pass "3. max_partitions without a topic_prefix is refused at auth load with the named reason"

echo "E2E-P156-TENANT-PARTITION-QUOTA: $PASS passed"
