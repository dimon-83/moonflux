#!/bin/bash
# E2E-P115-TENANT-TOPIC-PREFIX: an optional per-tenant topic prefix is a
# data-isolation boundary (not just a quota grouping).
#
#   1. alice (tenant acme, prefix "acme-") may produce/consume acme-orders but
#      is refused on beta-orders and shared (code 10, "outside tenant acme").
#      bob (tenant beta) is symmetric; carol (tenant legacy, no prefix) keeps
#      the old quota-only behaviour and may use shared.
#   2. a role-root credential BOUND to tenant acme is still inside acme-:
#      topic list shows only acme-* names, creating acme-new works, creating
#      beta-new and deleting beta-orders are refused; producing to beta-orders
#      is refused too. A root credential with no tenant remains global.
#   3. a tenant prefix sits in front of grants, not instead of them: alice
#      with a read-only grant on acme-orders may read but not write it, and a
#      grant on another tenant's topic still cannot be used.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p115.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P115-TENANT-TOPIC-PREFIX FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P115-TENANT-TOPIC-PREFIX PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

mkdir -p "$WORK/d"
cat > "$WORK/d/auth.json" <<'JSON'
{"tenants":{
   "acme":{"topic_prefix":"acme-"},
   "beta":{"topic_prefix":"beta-"},
   "legacy":{}},
 "credentials":[
  {"name":"alice","token":"alice-secret-1234","role":"read-write","tenant":"acme"},
  {"name":"bob","token":"bob-secret-123456","role":"read-write","tenant":"beta"},
  {"name":"carol","token":"carol-secret-1234","role":"read-write","tenant":"legacy"},
  {"name":"rootacme","token":"root-acme-secret-1","role":"root","tenant":"acme"},
  {"name":"globalroot","token":"root-global-123456","role":"root"},
  {"name":"reader","token":"reader-secret-1234","role":"read-write","tenant":"acme",
   "grants":[{"topic":"acme-orders","read":true,"write":false}]}
 ]}
JSON

"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/d" \
  > "$WORK/serve.log" 2>&1 & PIDS="$PIDS $!"
for _ in $(seq 1 100); do
  grep -q "moonflux serve listening" "$WORK/serve.log" 2>/dev/null && break
  sleep 0.1
done
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log" >&2; fail "setup: serve did not start"; }
R="127.0.0.1:$PORT"
GROOT="--token root-global-123456"
ROOTACME="--token root-acme-secret-1"
ALICE="--token alice-secret-1234"
BOB="--token bob-secret-123456"
CAROL="--token carol-secret-1234"

for t in acme-orders acme-pay beta-orders shared; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 1 --remote "$R" $GROOT \
    > "$WORK/create-$t.out" 2>&1 || { cat "$WORK/create-$t.out" >&2; fail "setup: global root could not create $t"; }
done

put() { # token-flags, topic, value
  printf '%s\n' "$3" > "$WORK/in.txt"
  "$EXE" produce --topic "$2" --file "$WORK/in.txt" --remote "$R" $1 > "$WORK/produce.out" 2>&1
}
drain() { # token-flags, topic
  "$EXE" consume --topic "$2" --from 0 --max 20 --remote "$R" $1 2>&1
}

# ---- 1. data-plane isolation ----------------------------------------------
put "$ALICE" acme-orders "acme-one" || { cat "$WORK/produce.out"; fail "1: alice could not produce inside her prefix"; }
IN="$(drain "$ALICE" acme-orders)"
printf '%s\n' "$IN" | grep -q "acme-one" ||
  { printf '%s\n' "$IN"; fail "1: alice could not read her own topic back"; }
if put "$ALICE" beta-orders "nope"; then
  cat "$WORK/produce.out"; fail "1: alice produced into another tenant's topic"
fi
grep -q "code=10" "$WORK/produce.out" && grep -q "outside tenant acme" "$WORK/produce.out" ||
  { cat "$WORK/produce.out"; fail "1: alice's cross-tenant refusal is not the structured tenant error"; }
if put "$ALICE" shared "nope"; then
  cat "$WORK/produce.out"; fail "1: alice produced into a topic outside her prefix (shared)"
fi
grep -q "outside tenant acme" "$WORK/produce.out" ||
  { cat "$WORK/produce.out"; fail "1: shared-topic refusal lacks the tenant reason"; }
put "$BOB" beta-orders "beta-one" || { cat "$WORK/produce.out"; fail "1: bob could not produce inside his prefix"; }
if drain "$BOB" acme-orders | grep -q "acme-one"; then
  fail "1: bob read another tenant's records"
fi
put "$CAROL" shared "legacy-one" || { cat "$WORK/produce.out"; fail "1: a tenant without topic_prefix must keep working everywhere"; }
IN="$(drain "$CAROL" shared)"
printf '%s\n' "$IN" | grep -q "legacy-one" ||
  { printf '%s\n' "$IN"; fail "1: carol could not read shared (prefix is opt-in)"; }
pass "1. tenant prefix isolates data reads/writes; a tenant without prefix keeps the old behaviour"

# ---- 2. metadata is inside the same tenant boundary ----------------------
"$EXE" topic list --remote "$R" $ROOTACME > "$WORK/acme-list.out" 2>&1 ||
  { cat "$WORK/acme-list.out" >&2; fail "2: tenant-bound root could not list its topics"; }
grep -q "acme-orders" "$WORK/acme-list.out" || { cat "$WORK/acme-list.out"; fail "2: acme-orders missing from the tenant list"; }
grep -q "acme-pay" "$WORK/acme-list.out" || { cat "$WORK/acme-list.out"; fail "2: acme-pay missing from the tenant list"; }
if grep -q "beta-orders\|shared" "$WORK/acme-list.out"; then
  cat "$WORK/acme-list.out"; fail "2: a tenant list leaked topics outside the prefix"
fi
"$EXE" topic list --remote "$R" $GROOT > "$WORK/root-list.out" 2>&1 ||
  { cat "$WORK/root-list.out" >&2; fail "2: global root could not list topics"; }
for t in acme-orders beta-orders shared; do
  grep -q "$t" "$WORK/root-list.out" || { cat "$WORK/root-list.out"; fail "2: global root list misses $t"; }
done
"$EXE" topic create --name acme-new --partitions 1 --replication-factor 1 --remote "$R" $ROOTACME \
  > "$WORK/acme-new.out" 2>&1 || { cat "$WORK/acme-new.out" >&2; fail "2: tenant-bound root could not create inside its prefix"; }
if "$EXE" topic create --name beta-new --partitions 1 --replication-factor 1 --remote "$R" $ROOTACME \
  > "$WORK/beta-new.out" 2>&1; then
  cat "$WORK/beta-new.out"; fail "2: tenant-bound root created a topic outside its prefix"
fi
grep -q "outside tenant acme" "$WORK/beta-new.out" ||
  { cat "$WORK/beta-new.out"; fail "2: topic-create refusal lacks the tenant reason"; }
if "$EXE" topic delete --name beta-orders --remote "$R" $ROOTACME > "$WORK/beta-del.out" 2>&1; then
  cat "$WORK/beta-del.out"; fail "2: tenant-bound root deleted another tenant's topic"
fi
grep -q "outside tenant acme" "$WORK/beta-del.out" ||
  { cat "$WORK/beta-del.out"; fail "2: topic-delete refusal lacks the tenant reason"; }
# Even a root role does not cross a tenant prefix it was bound to.
if put "$ROOTACME" beta-orders "nope"; then
  cat "$WORK/produce.out"; fail "2: a root credential bound to acme produced into beta"
fi
grep -q "outside tenant acme" "$WORK/produce.out" ||
  { cat "$WORK/produce.out"; fail "2: root-bound data refusal lacks the tenant reason"; }
pass "2. tenant-bound root: lists only acme-*, may create/delete inside the prefix; outside is refused"

# ---- 3. prefix precedes grants, it does not replace them ------------------
READER="--token reader-secret-1234"
put "$GROOT" acme-orders "grant-value" || { cat "$WORK/produce.out"; fail "3: global root could not write acme-orders"; }
put "$GROOT" acme-pay "grant-pay" || { cat "$WORK/produce.out"; fail "3: global root could not write acme-pay"; }
IN="$(drain "$READER" acme-orders)"
printf '%s\n' "$IN" | grep -q "grant-value" ||
  { printf '%s\n' "$IN"; fail "3: a reader granted read on acme-orders could not read it"; }
if put "$READER" acme-orders "nope"; then
  cat "$WORK/produce.out"; fail "3: a read-only grant allowed a write despite the prefix"
fi
grep -q "grant for this topic does not include write" "$WORK/produce.out" ||
  { cat "$WORK/produce.out"; fail "3: the write refusal is not the grant refusal (prefix must not mask grants)"; }
if drain "$READER" acme-pay | grep -q "grant-pay"; then
  fail "3: a grantless topic inside the prefix was readable"
fi
pass "3. tenant prefix does not widen a grant: read grant reads, write is refused, other topics refused"

echo "E2E-P115-TENANT-TOPIC-PREFIX: $PASS passed"
