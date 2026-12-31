#!/bin/bash
# E2E-P153-TENANT-TOPIC-QUOTA: auth.json tenant max_topics caps how many
# declared topics match its topic_prefix. Deletion releases the slot; a
# global root (no tenant) is not capped; another tenant's prefix is separate.
#
#   1. SC: acme has topic_prefix acme- and max_topics 1. rootacme creates
#      acme-one, then acme-two is refused code 10 naming the quota; deleting
#      acme-one lets acme-two be created. rootbeta creates beta-one (its own
#      quota-free prefix); the global root creates acme-global despite the
#      tenant's full quota. The denial is in audit.log.
#   2. standalone serve repeats the accept/refuse flow and audits the denial.
#   3. max_topics without topic_prefix is refused at SC startup.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p153.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P153_SC_PORT:-19865}"
GLOBAL="root-global-123456"
ROOTACME="root-acme-secret-1"
ROOTBETA="root-beta-secret-1"

fail() { echo "E2E-P153-TENANT-TOPIC-QUOTA FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P153-TENANT-TOPIC-QUOTA PASS: $*"; PASS=$((PASS + 1)); }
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
topic_create() { # remote token name
  "$EXE" topic create --name "$3" --partitions 1 --replication-factor 1 \
    --remote "$1" --token "$2" > "$WORK/create.out" 2>&1
}
topic_delete() { # remote token name
  "$EXE" topic delete --name "$3" --remote "$1" --token "$2" \
    > "$WORK/delete.out" 2>&1
}

for port in "$SC_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SC="127.0.0.1:$SC_PORT"
cat > "$WORK/auth.json" <<'JSON'
{"tenants":{
   "acme":{"topic_prefix":"acme-","max_topics":1},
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
topic_create "$SC" "$ROOTACME" acme-one ||
  { cat "$WORK/create.out"; fail "1: acme could not create its first topic"; }
if topic_create "$SC" "$ROOTACME" acme-two; then
  cat "$WORK/create.out" >&2
  fail "1: acme created a second topic with max_topics=1"
fi
grep -Eq 'code[ =]10' "$WORK/create.out" &&
  grep -q "tenant acme topic quota reached (max_topics=1)" "$WORK/create.out" ||
  { cat "$WORK/create.out" >&2; fail "1: the second acme topic was not refused by quota name"; }
grep -q 'tenant acme topic quota reached (max_topics=1)' "$WORK/sc/audit.log" ||
  { [ -f "$WORK/sc/audit.log" ] && cat "$WORK/sc/audit.log" >&2; fail "1: the topic-quota denial was not audited"; }
topic_delete "$SC" "$ROOTACME" acme-one ||
  { cat "$WORK/delete.out"; fail "1: acme could not delete its own topic"; }
topic_create "$SC" "$ROOTACME" acme-two ||
  { cat "$WORK/create.out"; fail "1: deleting acme-one did not release the topic quota"; }
topic_create "$SC" "$ROOTBETA" beta-one ||
  { cat "$WORK/create.out"; fail "1: beta's own prefix was blocked by acme's quota"; }
topic_create "$SC" "$GLOBAL" acme-global ||
  { cat "$WORK/create.out"; fail "1: the global root was capped by acme's tenant quota"; }
pass "1. acme is capped at one acme-* topic (code 10 by quota name, audited); deleting it frees the slot; beta and the global root are unaffected"

# ---- 2. standalone serve ---------------------------------------------------
mkdir -p "$WORK/serve"
cp "$WORK/auth.json" "$WORK/serve/auth.json"
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/serve" > "$WORK/serve.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.log"; fail "2: serve did not start"; }
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log"; fail "2: could not parse the serve port"; }
R="127.0.0.1:$PORT"
topic_create "$R" "$ROOTACME" acme-one ||
  { cat "$WORK/create.out"; fail "2: serve refused acme's first topic"; }
if topic_create "$R" "$ROOTACME" acme-two; then
  cat "$WORK/create.out" >&2
  fail "2: serve accepted a second acme topic with max_topics=1"
fi
grep -Eq 'code[ =]10' "$WORK/create.out" &&
  grep -q "tenant acme topic quota reached (max_topics=1)" "$WORK/create.out" ||
  { cat "$WORK/create.out" >&2; fail "2: serve's topic quota refusal was not by name"; }
topic_create "$R" "$ROOTBETA" beta-one ||
  { cat "$WORK/create.out"; fail "2: serve blocked beta's own prefix"; }
grep -q 'tenant acme topic quota reached (max_topics=1)' "$WORK/serve/audit.log" ||
  { [ -f "$WORK/serve/audit.log" ] && cat "$WORK/serve/audit.log" >&2; fail "2: serve did not audit the topic quota denial"; }
pass "2. standalone serve enforces the same topic quota at create time (accept, refuse by name with audit, other prefix unaffected)"

# ---- 3. startup validation -------------------------------------------------
mkdir -p "$WORK/bad"
cat > "$WORK/bad/auth.json" <<'JSON'
{"tenants":{"acme":{"max_topics":1}},"credentials":[]}
JSON
if "$EXE" sc --listen "127.0.0.1:0" --data-dir "$WORK/bad" > "$WORK/bad.out" 2>&1; then
  cat "$WORK/bad.out" >&2
  fail "3: max_topics without topic_prefix was accepted"
fi
grep -q "max_topics requires a non-empty topic_prefix" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: max_topics without topic_prefix was not refused by name"; }
pass "3. max_topics without a topic_prefix is refused at auth load with the named reason"

echo "E2E-P153-TENANT-TOPIC-QUOTA: $PASS passed"
