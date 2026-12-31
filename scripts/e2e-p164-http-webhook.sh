#!/bin/bash
# E2E-P164-HTTP-WEBHOOK: an independent inbound HTTP webhook receiver appends
# JSON records to a Moonflux topic, after authenticating the shared secret and
# only after the append succeeds. It is a bridge into the queue, not a
# pipeline source.
#
#   1. POST a JSON object (Authorization: Bearer) -> 202 accepted=1; POST a
#      JSON array (X-Webhook-Secret) -> 202 accepted=2. Both land in the local
#      topic with the X-Moonflux-Key header as the record key.
#   2. missing auth -> 401; wrong path -> 404; GET -> 405; malformed JSON -> 400.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p164.XXXXXX)"
PASS=0
PIDS=""
PORT="${MOONFLUX_P164_PORT:-19985}"
CLUSTER_HOOK_PORT="${MOONFLUX_P164_CLUSTER_HOOK_PORT:-20003}"
SC_PORT="${MOONFLUX_P164_SC_PORT:-20001}"
SPU_PORT="${MOONFLUX_P164_SPU_PORT:-20002}"
SECRET="webhook-secret-p164"

fail() { echo "E2E-P164-HTTP-WEBHOOK FAIL: $*" >&2; exit 1; }
wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
pass() { echo "E2E-P164-HTTP-WEBHOOK PASS: $*"; PASS=$((PASS + 1)); }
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
if lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $PORT is already in use; stop the process that owns it"
fi
mkdir -p "$WORK/d"
MOONFLUX_WEBHOOK_SECRET="$SECRET" "$EXE" webhook --listen "127.0.0.1:$PORT" \
  --data-dir "$WORK/d" --topic hook-in > "$WORK/webhook.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 100); do
  grep -q "webhook listening on" "$WORK/webhook.log" 2>/dev/null && break
  sleep 0.1
done
grep -q "webhook listening on" "$WORK/webhook.log" ||
  { cat "$WORK/webhook.log"; fail "setup: webhook receiver did not start"; }

post() { # body-file auth-header body-text -> echoes HTTP code
  local body_file="$1" auth="$2" body="$3"
  curl -sS --max-time 5 -o "$body_file" -w '%{http_code}' -X POST \
    "http://127.0.0.1:$PORT/webhook" -H "$auth" -H "Content-Type: application/json" \
    --data-binary "$body"
}

# ---- 1. authenticated JSON object and array --------------------------------
CODE="$(curl -sS --max-time 5 -o "$WORK/resp1" -w '%{http_code}' -X POST \
  "http://127.0.0.1:$PORT/webhook" -H "Authorization: Bearer $SECRET" \
  -H "Content-Type: application/json" -H "X-Moonflux-Key: dev1" \
  --data-binary '{"id":"a","value":1}')"
[ "$CODE" = "202" ] || { cat "$WORK/resp1"; fail "1: object POST returned $CODE, expected 202"; }
grep -q '"accepted":1' "$WORK/resp1" || { cat "$WORK/resp1"; fail "1: object POST did not report one accepted record"; }
CODE="$(curl -sS --max-time 5 -o "$WORK/resp2" -w '%{http_code}' -X POST \
  "http://127.0.0.1:$PORT/webhook" -H "X-Webhook-Secret: $SECRET" \
  -H "Content-Type: application/json" -H "X-Moonflux-Key: dev2" \
  --data-binary '[{"id":"b"},{"id":"c"}]')"
[ "$CODE" = "202" ] || { cat "$WORK/resp2"; fail "1: array POST returned $CODE, expected 202"; }
grep -q '"accepted":2' "$WORK/resp2" || { cat "$WORK/resp2"; fail "1: array POST did not report two accepted records"; }

"$EXE" consume --topic hook-in --from 0 --data-dir "$WORK/d" \
  > "$WORK/rows" 2> "$WORK/consume.err" ||
  { cat "$WORK/consume.err"; fail "1: consuming the webhook topic failed"; }
[ "$(wc -l < "$WORK/rows" | tr -d ' ')" -eq 3 ] ||
  { cat "$WORK/rows"; fail "1: expected three records in hook-in"; }
KEYS="$(cut -f3 "$WORK/rows" | tr '\n' ' ' | sed 's/ *$//')"
[ "$KEYS" = "dev1 dev2 dev2" ] ||
  { cat "$WORK/rows"; fail "1: X-Moonflux-Key was not applied as the record key (got [$KEYS])"; }
grep -q '"id":"a"' "$WORK/rows" && grep -q '"id":"c"' "$WORK/rows" ||
  { cat "$WORK/rows"; fail "1: accepted JSON values were not preserved"; }
pass "1. authenticated object and array POSTs appended three keyed records to the topic"

# ---- 2. refusal paths ------------------------------------------------------
CODE="$(curl -sS --max-time 5 -o "$WORK/noauth" -w '%{http_code}' -X POST \
  "http://127.0.0.1:$PORT/webhook" -H "Content-Type: application/json" \
  --data-binary '{"id":"noauth"}')"
[ "$CODE" = "401" ] || { cat "$WORK/noauth"; fail "2: missing secret returned $CODE, expected 401"; }
CODE="$(curl -sS --max-time 5 -o "$WORK/nopath" -w '%{http_code}' -X POST \
  "http://127.0.0.1:$PORT/elsewhere" -H "Authorization: Bearer $SECRET" \
  -H "Content-Type: application/json" --data-binary '{"id":"nopath"}')"
[ "$CODE" = "404" ] || { cat "$WORK/nopath"; fail "2: wrong path returned $CODE, expected 404"; }
CODE="$(curl -sS --max-time 5 -o "$WORK/get" -w '%{http_code}' -X GET \
  "http://127.0.0.1:$PORT/webhook" -H "Authorization: Bearer $SECRET")"
[ "$CODE" = "405" ] || { cat "$WORK/get"; fail "2: GET returned $CODE, expected 405"; }
CODE="$(post "$WORK/bad" "Authorization: Bearer $SECRET" '{not-json')"
[ "$CODE" = "400" ] || { cat "$WORK/bad"; fail "2: malformed JSON returned $CODE, expected 400"; }
pass "2. missing auth, wrong path, non-POST and malformed JSON are refused with 401/404/405/400"

# ---- 3. cluster target: the same receiver appends through an SC/leader ------
SC="127.0.0.1:$SC_PORT"
SPU="127.0.0.1:$SPU_PORT"
for port in "$SC_PORT" "$SPU_PORT" "$CLUSTER_HOOK_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "3: port $port is already in use"
  fi
done
mkdir -p "$WORK/sc" "$WORK/spu"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "3: sc did not start"; }
"$EXE" spu --id spu-p164 --listen "$SPU" --data-dir "$WORK/spu" --sc "$SC" \
  > "$WORK/spu.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/spu.log" "listening on" 150 ||
  { cat "$WORK/spu.log"; fail "3: spu did not start"; }
NODE_OK=no
for _ in $(seq 1 100); do
  if "$EXE" cluster nodes --remote "$SC" 2>/dev/null | grep -q spu-p164; then
    NODE_OK=yes; break
  fi
  sleep 0.1
done
[ "$NODE_OK" = "yes" ] ||
  { cat "$WORK/sc.log"; fail "3: spu-p164 did not register"; }
"$EXE" topic create --name hook-cluster --partitions 1 --replication-factor 1 \
  --remote "$SC" > "$WORK/create-cluster.out" 2>&1 ||
  { cat "$WORK/create-cluster.out"; fail "3: cluster topic create failed"; }
LEADER=""
for _ in $(seq 1 100); do
  LEADER="$("$EXE" cluster leader --topic hook-cluster --partition 0 --remote "$SC" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.1
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "3: cluster topic has no leader"; }
MOONFLUX_WEBHOOK_SECRET="$SECRET" "$EXE" webhook --listen "127.0.0.1:$CLUSTER_HOOK_PORT" \
  --control "$SC" --topic hook-cluster > "$WORK/webhook-cluster.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/webhook-cluster.log" "webhook listening on" 150 ||
  { cat "$WORK/webhook-cluster.log"; fail "3: cluster-backed webhook receiver did not start"; }
CODE="$(curl -sS --max-time 5 -o "$WORK/resp3" -w '%{http_code}' -X POST \
  "http://127.0.0.1:$CLUSTER_HOOK_PORT/webhook" -H "Authorization: Bearer $SECRET" \
  -H "Content-Type: application/json" -H "X-Moonflux-Key: cluster1" \
  --data-binary '{"id":"cluster"}' )"
[ "$CODE" = "202" ] || { cat "$WORK/resp3"; fail "3: cluster webhook POST returned $CODE"; }
"$EXE" consume --topic hook-cluster --from 0 --remote "$LEADER" \
  > "$WORK/cluster.rows" 2> "$WORK/cluster.consume.err" ||
  { cat "$WORK/cluster.consume.err"; fail "3: consuming the cluster hook topic failed"; }
[ "$(wc -l < "$WORK/cluster.rows" | tr -d ' ')" -eq 1 ] ||
  { cat "$WORK/cluster.rows"; fail "3: expected one cluster record"; }
[ "$(cut -f3 "$WORK/cluster.rows" | tr -d ' ')" = "cluster1" ] ||
  { cat "$WORK/cluster.rows"; fail "3: cluster record did not retain its key"; }
pass "3. a webhook receiver using --control appended through the SC to a cluster topic with its key intact"

echo "E2E-P164-HTTP-WEBHOOK: $PASS passed"
