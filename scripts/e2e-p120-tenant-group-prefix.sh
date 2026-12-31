#!/bin/bash
# E2E-P120-TENANT-GROUP-PREFIX: `group_prefix` on a tenant is a consumer-group
# isolation boundary, on both coordinators (serve and the cluster SC).
#
#   1. serve: alice(acme, group prefix acme-g-) and bob(beta, beta-g-) can
#      join their own groups but cannot join or commit another tenant's group;
#      group list/describe are Root-only (existing role table), so the
#      tenant-bound roots see only their prefix while the global root and a
#      no-prefix root see all. carol (tenant legacy) keeps the old join
#      behaviour and the no-prefix root keeps the old all-groups listing. Cross-tenant refusals are audited with a group field.
#   2. sc + spu: the same join/list/describe/commit checks go through the
#      control plane's group dispatcher; the data node stays unauthenticated.
#   3. an empty group_prefix is refused at auth-file load, not treated as
#      "no prefix".
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p120.XXXXXX)"
PASS=0
PIDS=""
if [ "${MOONFLUX_KEEP_WORK:-0}" = "1" ]; then echo "E2E-P120 work: $WORK"; fi

fail() { echo "E2E-P120-TENANT-GROUP-PREFIX FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P120-TENANT-GROUP-PREFIX PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  [ "${MOONFLUX_KEEP_WORK:-0}" = "1" ] || rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

cat > "$WORK/auth.json" <<'JSON'
{"tenants":{
   "acme":{"topic_prefix":"acme-","group_prefix":"acme-g-"},
   "beta":{"topic_prefix":"beta-","group_prefix":"beta-g-"},
   "legacy":{}},
 "credentials":[
  {"name":"alice","token":"alice-secret-1234","role":"read-write","tenant":"acme"},
  {"name":"bob","token":"bob-secret-123456","role":"read-write","tenant":"beta"},
  {"name":"carol","token":"carol-secret-1234","role":"read-write","tenant":"legacy"},
  {"name":"rootacme","token":"root-acme-secret-1","role":"root","tenant":"acme"},
  {"name":"rootbeta","token":"root-beta-secret-1","role":"root","tenant":"beta"},
  {"name":"rootlegacy","token":"root-legacy-secret","role":"root","tenant":"legacy"},
  {"name":"globalroot","token":"root-global-123456","role":"root"}
 ]}
JSON
GLOBAL_TOKEN="root-global-123456"
ROOTACME_TOKEN="root-acme-secret-1"
ROOTBETA_TOKEN="root-beta-secret-1"
ROOTLEGACY_TOKEN="root-legacy-secret"
ALICE_TOKEN="alice-secret-1234"
BOB_TOKEN="bob-secret-123456"
CAROL_TOKEN="carol-secret-1234"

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
list_groups() { # remote token
  "$EXE" group list --remote "$1" --token "$2" 2>/dev/null
}
list_has() { # output group
  printf '%s\n' "$1" | grep -q "^$2"$'\t'
}
list_lacks() { # output group
  ! printf '%s\n' "$1" | grep -q "^$2"$'\t'
}

# ---- 1. standalone serve -----------------------------------------------
mkdir -p "$WORK/serve"
cp "$WORK/auth.json" "$WORK/serve/auth.json"
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/serve" \
  > "$WORK/serve.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.log" >&2; fail "1: serve did not start"; }
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log" >&2; fail "1: could not parse the serve port"; }
R="127.0.0.1:$PORT"

for t in acme-orders beta-orders shared; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 1 \
    --remote "$R" --token "$GLOBAL_TOKEN" > "$WORK/create-$t.out" 2>&1 ||
    { cat "$WORK/create-$t.out" >&2; fail "1: global root could not create $t"; }
done
printf 'acme-one\n' > "$WORK/in-acme.txt"
"$EXE" produce --topic acme-orders --file "$WORK/in-acme.txt" --remote "$R" \
  --token "$ALICE_TOKEN" > "$WORK/p-acme.out" 2>&1 ||
  { cat "$WORK/p-acme.out" >&2; fail "1: alice could not produce in her topic"; }
printf 'beta-one\n' > "$WORK/in-beta.txt"
"$EXE" produce --topic beta-orders --file "$WORK/in-beta.txt" --remote "$R" \
  --token "$BOB_TOKEN" > "$WORK/p-beta.out" 2>&1 ||
  { cat "$WORK/p-beta.out" >&2; fail "1: bob could not produce in his topic"; }
printf 'shared-one\n' > "$WORK/in-shared.txt"
"$EXE" produce --topic shared --file "$WORK/in-shared.txt" --remote "$R" \
  --token "$CAROL_TOKEN" > "$WORK/p-shared.out" 2>&1 ||
  { cat "$WORK/p-shared.out" >&2; fail "1: carol could not produce in shared"; }

join_group "$R" "$ALICE_TOKEN" acme-g-one acme-orders m1 ||
  { cat "$WORK/join.out" >&2; fail "1: alice could not join her own group"; }
join_group "$R" "$BOB_TOKEN" beta-g-one beta-orders m2 ||
  { cat "$WORK/join.out" >&2; fail "1: bob could not join his own group"; }
join_group "$R" "$CAROL_TOKEN" free-g shared m3 ||
  { cat "$WORK/join.out" >&2; fail "1: legacy tenant carol could not join an unprefixed group"; }
join_group "$R" "$GLOBAL_TOKEN" global-g shared m4 ||
  { cat "$WORK/join.out" >&2; fail "1: global root could not join a global group"; }
join_group "$R" "$ROOTACME_TOKEN" acme-g-root acme-orders m5 ||
  { cat "$WORK/join.out" >&2; fail "1: acme-bound root could not join an acme group"; }

OUT="$(list_groups "$R" "$ROOTACME_TOKEN")"
list_has "$OUT" acme-g-one && list_has "$OUT" acme-g-root &&
  list_lacks "$OUT" beta-g-one && list_lacks "$OUT" free-g &&
  list_lacks "$OUT" global-g ||
  { printf '%s\n' "$OUT" >&2; fail "1: the acme-bound root's group list was not limited to acme-g-*"; }
OUT="$(list_groups "$R" "$ROOTBETA_TOKEN")"
list_has "$OUT" beta-g-one && list_lacks "$OUT" acme-g-one ||
  { printf '%s\n' "$OUT" >&2; fail "1: the beta-bound root's group list was not limited to beta-g-*"; }
OUT="$(list_groups "$R" "$GLOBAL_TOKEN")"
list_has "$OUT" acme-g-one && list_has "$OUT" beta-g-one &&
  list_has "$OUT" free-g && list_has "$OUT" global-g ||
  { printf '%s\n' "$OUT" >&2; fail "1: the global root did not see all groups"; }
OUT="$(list_groups "$R" "$ROOTLEGACY_TOKEN")"
list_has "$OUT" acme-g-one && list_has "$OUT" beta-g-one &&
  list_has "$OUT" free-g && list_has "$OUT" global-g ||
  { printf '%s\n' "$OUT" >&2; fail "1: the no-prefix root lost the old all-groups behaviour"; }
pass "1a. group lists are filtered for acme/beta bound roots; global root and the no-prefix root see all"

if join_group "$R" "$ALICE_TOKEN" beta-g-hack beta-orders m9; then
  cat "$WORK/join.out" >&2
  fail "1: alice joined a group outside acme-g-"
fi
grep -Eq 'code[ =]10' "$WORK/join.out" && grep -q "outside tenant acme" "$WORK/join.out" &&
  grep -q "group prefix acme-g-" "$WORK/join.out" ||
  { cat "$WORK/join.out" >&2; fail "1: cross-tenant join did not fail with the tenant reason"; }
if "$EXE" group describe --name beta-g-one --remote "$R" --token "$ROOTACME_TOKEN" \
    > "$WORK/describe.out" 2>&1; then
  cat "$WORK/describe.out" >&2
  fail "1: the acme-bound root described another tenant's group"
fi
grep -Eq 'code[ =]10' "$WORK/describe.out" && grep -q "outside tenant acme" "$WORK/describe.out" ||
  { cat "$WORK/describe.out" >&2; fail "1: cross-tenant group describe was not refused by tenant"; }
if "$EXE" group commit --group beta-g-one --member m2 --topic beta-orders \
    --partition 0 --offset 0 --epoch 1 --remote "$R" --token "$ALICE_TOKEN" \
    > "$WORK/commit.out" 2>&1; then
  cat "$WORK/commit.out" >&2
  fail "1: alice committed to another tenant's group"
fi
grep -Eq 'code[ =]10' "$WORK/commit.out" && grep -q "outside tenant acme" "$WORK/commit.out" ||
  { cat "$WORK/commit.out" >&2; fail "1: cross-tenant group commit was not refused by tenant"; }
"$EXE" group describe --name acme-g-one --remote "$R" --token "$ROOTACME_TOKEN" \
  > "$WORK/describe-own.out" 2>&1 ||
  { cat "$WORK/describe-own.out" >&2; fail "1: the acme-bound root could not describe its own group"; }
grep -q "group acme-g-one" "$WORK/describe-own.out" ||
  { cat "$WORK/describe-own.out" >&2; fail "1: own-group describe returned the wrong group"; }
grep -q '"group":"beta-g-hack"' "$WORK/serve/audit.log" &&
  grep -q "outside tenant acme" "$WORK/serve/audit.log" ||
  { cat "$WORK/serve/audit.log" >&2; fail "1: the cross-tenant denial was not audited with a group field"; }
pass "1b. join/describe/commit outside the prefix fail with code 10 and audit the group; own-group operations work"

# ---- 2. cluster SC coordinator -----------------------------------------
mkdir -p "$WORK/sc" "$WORK/spu"
cp "$WORK/auth.json" "$WORK/sc/auth.json"
"$EXE" sc --listen 127.0.0.1:0 --data-dir "$WORK/sc" \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log" >&2; fail "2: sc did not start"; }
SCPORT="$(grep "moonflux sc listening" "$WORK/sc.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$SCPORT" ] || { cat "$WORK/sc.log" >&2; fail "2: could not parse the sc port"; }
SC="127.0.0.1:$SCPORT"
"$EXE" spu --id spu-a --listen 127.0.0.1:0 --data-dir "$WORK/spu" \
  --sc "$SC" --token "$GLOBAL_TOKEN" > "$WORK/spu.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/spu.log" "listening on" 150 ||
  { cat "$WORK/spu.log" >&2; fail "2: spu did not start"; }
NODES=""
for _ in $(seq 1 120); do
  NODES="$("$EXE" cluster nodes --remote "$SC" --token "$GLOBAL_TOKEN" 2>/dev/null || true)"
  case "$NODES" in *spu-a*) break ;; esac
  sleep 0.25
done
case "$NODES" in *spu-a*) ;; *) cat "$WORK/sc.log" >&2; fail "2: spu did not register with the authenticated SC" ;; esac
for t in acme-orders beta-orders; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 1 \
    --remote "$SC" --token "$GLOBAL_TOKEN" > "$WORK/ct-$t.out" 2>&1 ||
    { cat "$WORK/ct-$t.out" >&2; fail "2: could not create $t on the cluster"; }
done
join_group "$SC" "$ALICE_TOKEN" acme-g-one acme-orders m1 ||
  { cat "$WORK/join.out" >&2; fail "2: alice could not join an acme group on SC"; }
join_group "$SC" "$BOB_TOKEN" beta-g-one beta-orders m2 ||
  { cat "$WORK/join.out" >&2; fail "2: bob could not join a beta group on SC"; }
join_group "$SC" "$GLOBAL_TOKEN" global-g acme-orders m3 ||
  { cat "$WORK/join.out" >&2; fail "2: global root could not join a group on SC"; }
OUT="$(list_groups "$SC" "$ROOTACME_TOKEN")"
list_has "$OUT" acme-g-one && list_lacks "$OUT" beta-g-one && list_lacks "$OUT" global-g ||
  { printf '%s\n' "$OUT" >&2; fail "2: SC group list was not filtered for the acme-bound root"; }
OUT="$(list_groups "$SC" "$GLOBAL_TOKEN")"
list_has "$OUT" acme-g-one && list_has "$OUT" beta-g-one && list_has "$OUT" global-g ||
  { printf '%s\n' "$OUT" >&2; fail "2: SC group list was not complete for the global root"; }
if join_group "$SC" "$ALICE_TOKEN" beta-g-hack beta-orders m9; then
  cat "$WORK/join.out" >&2
  fail "2: alice joined a beta group through SC"
fi
grep -Eq 'code[ =]10' "$WORK/join.out" && grep -q "outside tenant acme" "$WORK/join.out" ||
  { cat "$WORK/join.out" >&2; fail "2: SC cross-tenant join did not carry the tenant reason"; }
if "$EXE" group describe --name beta-g-one --remote "$SC" --token "$ROOTACME_TOKEN" \
    > "$WORK/cdescribe.out" 2>&1; then
  cat "$WORK/cdescribe.out" >&2
  fail "2: the acme-bound root described beta-g-one through SC"
fi
if "$EXE" group commit --group beta-g-one --member m2 --topic beta-orders \
    --partition 0 --offset 0 --epoch 1 --remote "$SC" --token "$ALICE_TOKEN" \
    > "$WORK/ccommit.out" 2>&1; then
  cat "$WORK/ccommit.out" >&2
  fail "2: alice committed to beta-g-one through SC"
fi
"$EXE" group describe --name acme-g-one --remote "$SC" --token "$ROOTACME_TOKEN" \
  > "$WORK/cdescribe-own.out" 2>&1 ||
  { cat "$WORK/cdescribe-own.out" >&2; fail "2: the acme-bound root could not describe acme-g-one through SC"; }
grep -q '"group":"beta-g-hack"' "$WORK/sc/audit.log" ||
  { cat "$WORK/sc/audit.log" >&2; fail "2: SC did not audit the group denial"; }
pass "2. the SC group dispatcher enforces the same prefix on join/list/describe/commit and audits denials"

# ---- 3. invalid tenant configuration -----------------------------------
mkdir -p "$WORK/bad"
cat > "$WORK/bad/auth.json" <<'JSON'
{"tenants":{"acme":{"group_prefix":""}},
 "credentials":[{"name":"alice","token":"alice-secret-1234","role":"root","tenant":"acme"}]}
JSON
if "$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad" \
    > "$WORK/bad.out" 2>&1; then
  cat "$WORK/bad.out" >&2
  fail "3: an empty group_prefix was accepted"
fi
grep -q "group_prefix must not be empty" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: the empty group_prefix refusal did not name the field"; }
pass "3. an empty tenant group_prefix is a startup error"

echo "E2E-P120-TENANT-GROUP-PREFIX: $PASS passed"
