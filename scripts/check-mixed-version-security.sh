#!/bin/bash
# Probe (needs an older build, so not in gates.sh): the mixed-version matrix
# under authentication AND mutual TLS.
#
#   1. NEW sc + NEW spu, driven by the OLD CLI   (old secure client -> new servers)
#   2. OLD sc + OLD spu, driven by the NEW CLI   (new secure client -> old servers)
#   3. NEW sc + OLD spu                          (old data node, new secure SC)
#   4. OLD sc + NEW spu                          (new data node, old secure SC)
#
# Every scenario starts both listeners with --tls-cert/--tls-key/--tls-ca and
# --tls-require-client, and with an auth table requiring tokens. Each asserts
# registration, topic create, leader, produce, consume, HW/LEO 2 2, and
# byte-identical replica segment files. A missing token and a plaintext control
# request must both fail in every combination.
#
# Usage: scripts/check-mixed-version-security.sh <old-cli> [new-cli]
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
OLD="${1:?usage: scripts/check-mixed-version-security.sh <old-cli> [new-cli]}"
NEW="${2:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$OLD" ] || { echo "old cli not executable: $OLD" >&2; exit 2; }
[ -x "$NEW" ] || { echo "new cli not executable: $NEW" >&2; exit 2; }
unset MOONFLUX_TOKEN

W="$(mktemp -d /tmp/mf-mixedsec.XXXXXX)"
SC_PORT=19941; A_PORT=19942; B_PORT=19943
SC="127.0.0.1:$SC_PORT"
PIDS=""
PASS=0

fail() { echo "MIXED-SECURITY FAIL: $*" >&2; exit 1; }
pass() { echo "MIXED-SECURITY PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for p in $PIDS; do kill -9 "$p" 2>/dev/null || true; done
  for p in $PIDS; do wait "$p" 2>/dev/null || true; done
  [ "${MOONFLUX_KEEP_WORK:-0}" = "1" ] || rm -rf "$W"
}
trap cleanup EXIT
if [ "${MOONFLUX_KEEP_WORK:-0}" = "1" ]; then echo "MIXED-SECURITY work: $W"; fi
command -v openssl > /dev/null 2>&1 ||
  { echo "MIXED-SECURITY: openssl is required for the TLS probe" >&2; exit 2; }

wait_log() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
ports_free() {
  local i=0
  while [ "$i" -lt 120 ]; do
    if ! lsof -i ":$SC_PORT" -sTCP:LISTEN > /dev/null 2>&1 &&
      ! lsof -i ":$A_PORT" -sTCP:LISTEN > /dev/null 2>&1 &&
      ! lsof -i ":$B_PORT" -sTCP:LISTEN > /dev/null 2>&1; then
      return 0
    fi
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
stop_cluster() {
  for p in $PIDS; do kill -9 "$p" 2>/dev/null || true; done
  for p in $PIDS; do wait "$p" 2>/dev/null || true; done
  PIDS=""
  ports_free || fail "cluster processes did not release their ports"
}

gen_certs() {
  local d="$1"
  openssl req -x509 -newkey rsa:2048 -nodes -keyout "$d/ca.key" \
    -out "$d/ca.pem" -days 2 -subj "/CN=moonflux-mixedsec-ca" 2>/dev/null
  for name in sc spu-a spu-b client; do
    openssl req -newkey rsa:2048 -nodes -keyout "$d/$name.key" \
      -out "$d/$name.csr" -subj "/CN=$name" 2>/dev/null
    printf 'subjectAltName=DNS:%s,DNS:localhost,IP:127.0.0.1\n' "$name" \
      > "$d/$name.ext"
    openssl x509 -req -in "$d/$name.csr" -CA "$d/ca.pem" \
      -CAkey "$d/ca.key" -CAcreateserial -out "$d/$name.pem" \
      -days 2 -extfile "$d/$name.ext" 2>/dev/null
  done
}
gen_certs "$W" || fail "certificate generation failed"

cat > "$W/auth.json" <<'JSON'
{"credentials":[
  {"name":"root","token":"root-token-123456","role":"root"},
  {"name":"node-a","token":"spu-a-node-token","role":"node"},
  {"name":"node-b","token":"spu-b-node-token","role":"node"},
  {"name":"reader","token":"reader-secret-1234","role":"read-only"}
]}
JSON
CLIENT_TLS=(
  --tls-ca "$W/ca.pem"
  --tls-cert "$W/client.pem"
  --tls-key "$W/client.key"
)
ROOT_TOKEN=(--token root-token-123456)

run_scenario() { # name sc-binary spu-binary cli-binary
  local name="$1" scbin="$2" spubin="$3" cli="$4"
  local D="$W/$name"
  mkdir -p "$D/sc" "$D/a" "$D/b"
  echo "--- $name (sc=$(basename "$scbin"), spu=$(basename "$spubin"), cli=$(basename "$cli"))"
  cp "$W/auth.json" "$D/sc/auth.json"
  cp "$W/auth.json" "$D/a/auth.json"
  cp "$W/auth.json" "$D/b/auth.json"

  "$scbin" sc --listen "$SC" --data-dir "$D/sc" \
    --tls-cert "$W/sc.pem" --tls-key "$W/sc.key" --tls-ca "$W/ca.pem" \
    --tls-require-client > "$D/sc.log" 2>&1 & PIDS="$PIDS $!"
  wait_log "$D/sc.log" "moonflux sc listening" 150 ||
    { cat "$D/sc.log" >&2; fail "$name: sc did not start"; }
  wait_log "$D/sc.log" "authentication ENABLED" 150 ||
    { cat "$D/sc.log" >&2; fail "$name: sc did not announce authentication"; }

  "$spubin" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$D/a" \
    --sc "$SC" --token spu-a-node-token \
    --tls-cert "$W/spu-a.pem" --tls-key "$W/spu-a.key" --tls-ca "$W/ca.pem" \
    --tls-require-client > "$D/a.log" 2>&1 & PIDS="$PIDS $!"
  "$spubin" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$D/b" \
    --sc "$SC" --token spu-b-node-token \
    --tls-cert "$W/spu-b.pem" --tls-key "$W/spu-b.key" --tls-ca "$W/ca.pem" \
    --tls-require-client > "$D/b.log" 2>&1 & PIDS="$PIDS $!"
  wait_log "$D/a.log" "listening on" 150 ||
    { cat "$D/a.log" >&2; fail "$name: spu-a did not start"; }
  wait_log "$D/b.log" "listening on" 150 ||
    { cat "$D/b.log" >&2; fail "$name: spu-b did not start"; }

  local nodes=""
  for _ in $(seq 1 120); do
    nodes="$("$cli" cluster nodes --remote "$SC" "${CLIENT_TLS[@]}" "${ROOT_TOKEN[@]}" 2>/dev/null || true)"
    case "$nodes" in *spu-a*spu-b*|*spu-b*spu-a*) break ;; esac
    sleep 0.25
  done
  case "$nodes" in
    *spu-a*spu-b*|*spu-b*spu-a*) ;;
    *) echo "$nodes" >&2; cat "$D/a.log" "$D/b.log" >&2; fail "$name: CLI did not see both nodes over mutual TLS" ;;
  esac

  "$cli" topic create --name events --partitions 1 --replication-factor 2 \
    --remote "$SC" "${CLIENT_TLS[@]}" "${ROOT_TOKEN[@]}" > "$D/topic.out" 2>&1 ||
    { cat "$D/topic.out" >&2; fail "$name: topic create over TLS+auth failed"; }
  local leader=""
  for _ in $(seq 1 120); do
    leader="$("$cli" cluster leader --topic events --remote "$SC" "${CLIENT_TLS[@]}" "${ROOT_TOKEN[@]}" 2>/dev/null || true)"
    [ -n "$leader" ] && break
    leader=""
    sleep 0.25
  done
  [ -n "$leader" ] || { cat "$D/sc.log" >&2; fail "$name: no leader"; }

  printf 'secure-one\nsecure-two\n' > "$D/in.txt"
  "$cli" produce --topic events --file "$D/in.txt" --remote "$leader" \
    "${CLIENT_TLS[@]}" "${ROOT_TOKEN[@]}" > "$D/produce.out" 2>&1 ||
    { cat "$D/produce.out" >&2; fail "$name: produce over TLS+auth failed"; }
  local out=""
  for _ in $(seq 1 120); do
    out="$("$cli" cluster offsets --topic events --remote "$leader" \
      "${CLIENT_TLS[@]}" "${ROOT_TOKEN[@]}" 2>/dev/null || true)"
    [ "$out" = "2 2" ] && break
    sleep 0.25
  done
  [ "$out" = "2 2" ] || { cat "$D/a.log" "$D/b.log" >&2; fail "$name: HW/LEO did not reach 2 2 (got $out)"; }
  cmp -s <(cat "$D/a/topics/events/partition-0/"*.log) <(cat "$D/b/topics/events/partition-0/"*.log) ||
    fail "$name: replicas differ under TLS+auth"
  "$cli" consume --topic events --remote "$leader" \
    "${CLIENT_TLS[@]}" "${ROOT_TOKEN[@]}" > "$D/read.out" 2> "$D/read.err" ||
    { cat "$D/read.err" >&2; fail "$name: consume over TLS+auth failed"; }
  grep -q $'\tsecure-one' "$D/read.out" && grep -q $'\tsecure-two' "$D/read.out" ||
    { cat "$D/read.out" >&2; fail "$name: the two secure records were not readable"; }

  # a missing token on an otherwise valid mutual-TLS connection must be refused
  printf 'denied\n' > "$D/deny.txt"
  if "$cli" produce --topic events --file "$D/deny.txt" --remote "$leader" \
      "${CLIENT_TLS[@]}" > "$D/notoken.out" 2>&1; then
    cat "$D/notoken.out" >&2
    fail "$name: produce without a token succeeded"
  fi
  # a plaintext control request to the mutual-TLS listener must be refused
  if "$cli" cluster nodes --remote "$SC" "${ROOT_TOKEN[@]}" \
      > "$D/plain.out" 2>&1; then
    cat "$D/plain.out" >&2
    fail "$name: a plaintext control request succeeded on the TLS listener"
  fi
  stop_cluster
  pass "$name: mutual TLS + tokens, two records, HW/LEO 2 2, identical bytes; no-token and plaintext refused"
}

run_scenario "new-sc+new-spu/old-cli" "$NEW" "$NEW" "$OLD"
run_scenario "old-sc+old-spu/new-cli" "$OLD" "$OLD" "$NEW"
run_scenario "new-sc/old-spu" "$NEW" "$OLD" "$NEW"
run_scenario "old-sc/new-spu" "$OLD" "$NEW" "$NEW"

echo "MIXED-SECURITY DONE $PASS scenario(s)"
