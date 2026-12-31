#!/bin/bash
# E2E-P148-MEMBER-PREFIX: a tenant's optional member_prefix scopes group
# member ids. Two tenants with the same group_prefix may share a group, but
# each may only join/heartbeat/leave/commit as a member inside its own prefix.
#
#   1. SC + spu: tenant acme and beta both have group_prefix g- but member
#      prefixes acme-m- / beta-m-; a legacy tenant has no member_prefix.
#      Each tenant joins the shared group g-shared with its own member id and
#      reads the record; trying the other tenant's member id is refused code
#      10 naming the tenant's member prefix and audited with group/member.
#      The legacy tenant can still use any member id.
#   2. the same matching/refusing pairs on standalone serve.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p148.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P148_SC_PORT:-19915}"
SPU_PORT="${MOONFLUX_P148_SPU_PORT:-19916}"
GLOBAL="root-global-123456"
ROOTACME="root-acme-secret-1"
ROOTBETA="root-beta-secret-1"
ROOTLEGACY="root-legacy-secret"
NODE_OK="node-ok-secret-1"

fail() { echo "E2E-P148-MEMBER-PREFIX FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P148-MEMBER-PREFIX PASS: $*"; PASS=$((PASS + 1)); }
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
join_group() { # remote token group topic member
  "$EXE" consume --topic "$4" --group "$3" --member "$5" --from 0 \
    --remote "$1" --token "$2" > "$WORK/join.out" 2>&1
}

for port in "$SC_PORT" "$SPU_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SC="127.0.0.1:$SC_PORT"
cat > "$WORK/auth.json" <<'JSON'
{"tenants":{
   "acme":{"group_prefix":"g-","member_prefix":"acme-m-"},
   "beta":{"group_prefix":"g-","member_prefix":"beta-m-"},
   "legacy":{}},
 "credentials":[
   {"name":"root","token":"root-global-123456","role":"root"},
   {"name":"nodeglobal","token":"node-ok-secret-1","role":"node"},
   {"name":"rootacme","token":"root-acme-secret-1","role":"root","tenant":"acme"},
   {"name":"rootbeta","token":"root-beta-secret-1","role":"root","tenant":"beta"},
   {"name":"rootlegacy","token":"root-legacy-secret","role":"root","tenant":"legacy"}
 ]}
JSON

# ---- 1. SC shared group under overlapping group prefixes ----------------
mkdir -p "$WORK/sc"
cp "$WORK/auth.json" "$WORK/sc/auth.json"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "1: sc did not start"; }
"$EXE" spu --id spu-p148 --listen "127.0.0.1:$SPU_PORT" --data-dir "$WORK/spu" \
  --sc "$SC" --token "$NODE_OK" > "$WORK/spu.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/spu.log" "listening on" 150 ||
  { cat "$WORK/spu.log"; fail "1: spu did not start"; }
"$EXE" topic create --name t --partitions 1 --replication-factor 1 \
  --remote "$SC" --token "$GLOBAL" > "$WORK/create.out" 2>&1 ||
  { cat "$WORK/create.out"; fail "1: topic create failed"; }
LEADER=""
for _ in $(seq 1 120); do
  LEADER="$("$EXE" cluster leader --topic t --partition 0 --remote "$SC" --token "$GLOBAL" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "1: topic t has no leader"; }
printf 'one\n' > "$WORK/rec.txt"
"$EXE" produce --topic t --partition 0 --file "$WORK/rec.txt" \
  --remote "$LEADER" --token "$GLOBAL" > "$WORK/prod.out" 2>&1 ||
  { cat "$WORK/prod.out"; fail "1: produce failed"; }
for _ in $(seq 1 80); do
  OUT="$("$EXE" cluster offsets --topic t --partition 0 --remote "$LEADER" --token "$GLOBAL" 2>/dev/null || true)"
  [ "$OUT" = "1 1" ] && break
  sleep 0.25
done
[ "$OUT" = "1 1" ] || { cat "$WORK/sc.log"; fail "1: topic t did not reach 1 1"; }

join_group "$SC" "$ROOTACME" g-shared t acme-m-1 ||
  { cat "$WORK/join.out"; fail "1: acme could not join the shared group with its prefixed member id"; }
join_group "$SC" "$ROOTBETA" g-shared t beta-m-1 ||
  { cat "$WORK/join.out"; fail "1: beta could not join the shared group with its prefixed member id"; }
join_group "$SC" "$ROOTLEGACY" g-shared t any-legacy-member ||
  { cat "$WORK/join.out"; fail "1: the legacy tenant (no member_prefix) could not use an arbitrary member id"; }

if join_group "$SC" "$ROOTACME" g-shared t beta-m-1; then
  cat "$WORK/join.out" >&2
  fail "1: acme joined the shared group as beta's member id"
fi
grep -Eq 'code[ =]10' "$WORK/join.out" &&
  grep -q "may not act as group member beta-m-1" "$WORK/join.out" &&
  grep -q "member prefix acme-m-" "$WORK/join.out" ||
  { cat "$WORK/join.out" >&2; fail "1: acme's cross-tenant member id was not refused by member prefix"; }
if join_group "$SC" "$ROOTBETA" g-shared t acme-m-1; then
  cat "$WORK/join.out" >&2
  fail "1: beta joined the shared group as acme's member id"
fi
grep -Eq 'code[ =]10' "$WORK/join.out" &&
  grep -q "may not act as group member acme-m-1" "$WORK/join.out" &&
  grep -q "member prefix beta-m-" "$WORK/join.out" ||
  { cat "$WORK/join.out" >&2; fail "1: beta's cross-tenant member id was not refused by member prefix"; }
grep -q '"group":"g-shared"' "$WORK/sc/audit.log" &&
  grep -q '"member":"beta-m-1"' "$WORK/sc/audit.log" &&
  grep -q '"member":"acme-m-1"' "$WORK/sc/audit.log" ||
  { [ -f "$WORK/sc/audit.log" ] && cat "$WORK/sc/audit.log" >&2; fail "1: member-prefix denials were not audited with group and member"; }
pass "1. with overlapping group prefixes acme and beta each join g-shared only under their own member_prefix; cross-member attempts are code 10 with audit, and the legacy tenant keeps the shared namespace"

# ---- 2. standalone serve enforces the same member prefix ----------------
mkdir -p "$WORK/serve"
cp "$WORK/auth.json" "$WORK/serve/auth.json"
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/serve" --token "$GLOBAL" \
  > "$WORK/serve.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.log"; fail "2: serve did not start"; }
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log"; fail "2: could not parse the serve port"; }
R="127.0.0.1:$PORT"
"$EXE" topic create --name t --partitions 1 --replication-factor 1 \
  --remote "$R" --token "$GLOBAL" > "$WORK/create-serve.out" 2>&1 ||
  { cat "$WORK/create-serve.out"; fail "2: serve topic create failed"; }
"$EXE" produce --topic t --partition 0 --file "$WORK/rec.txt" \
  --remote "$R" --token "$GLOBAL" > "$WORK/prod-serve.out" 2>&1 ||
  { cat "$WORK/prod-serve.out"; fail "2: serve produce failed"; }
join_group "$R" "$ROOTACME" g-serve t acme-m-9 ||
  { cat "$WORK/join.out"; fail "2: serve refused acme's own prefixed member id"; }
if join_group "$R" "$ROOTACME" g-serve t beta-m-9; then
  cat "$WORK/join.out" >&2
  fail "2: serve accepted acme acting as beta's member id"
fi
grep -Eq 'code[ =]10' "$WORK/join.out" &&
  grep -q "may not act as group member beta-m-9" "$WORK/join.out" &&
  grep -q "member prefix acme-m-" "$WORK/join.out" ||
  { cat "$WORK/join.out" >&2; fail "2: serve's member-prefix refusal was not by name"; }
grep -q '"member":"beta-m-9"' "$WORK/serve/audit.log" ||
  { [ -f "$WORK/serve/audit.log" ] && cat "$WORK/serve/audit.log" >&2; fail "2: serve did not audit the member-prefix denial"; }
pass "2. standalone serve accepts a member inside the tenant prefix and refuses another tenant's member id with code 10 and audit"

echo "E2E-P148-MEMBER-PREFIX: $PASS passed"
