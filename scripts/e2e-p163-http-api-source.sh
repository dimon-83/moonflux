#!/bin/bash
# E2E-P163-HTTP-API-SOURCE: a JSON API source can acquire a token, POST a
# template request, extract items from a nested JSON field and walk pages.
# The fixture gives each token exactly one API request, so the second page
# forces a 401 -> refresh -> retry of the same page. The legacy http source is
# untouched (p44/p45/p46 regressions remain the evidence for it).
#
#   1. page mode: POST body carries {page}/{size}; response data.items yields
#      keys a,b,c; token requests use env-expanded credentials and form
#      content type; API requests use JSON content type; page 2 is retried
#      after a 401; request pacing is >= the configured minimum.
#   2. cursor mode: response {items,next} drives the next POST body; the same
#      item/key extraction finishes on an empty next token.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p163.XXXXXX)"
PASS=0
PIDS=""
PORT="${MOONFLUX_P163_PORT:-19984}"

fail() { echo "E2E-P163-HTTP-API-SOURCE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P163-HTTP-API-SOURCE PASS: $*"; PASS=$((PASS + 1)); }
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
python3 "$ROOT/scripts/http_api_fixture_server.py" --port "$PORT" \
  --log "$WORK/api.jsonl" --client-id test-client --client-secret test-secret \
  --token-uses 1 > "$WORK/fixture.log" 2>&1 &
PIDS="$PIDS $!"
for _ in $(seq 1 100); do
  lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1 && break
  sleep 0.1
done
lsof -i ":$PORT" -sTCP:LISTEN >/dev/null 2>&1 ||
  { cat "$WORK/fixture.log"; fail "setup: HTTP API fixture did not start"; }
API="http://127.0.0.1:$PORT"

make_spec() { # name mode source_url body items next out
  local name="$1" mode="$2" url="$3" body="$4" items="$5" next="$6" out="$7"
  python3 - "$name" "$mode" "$url" "$body" "$items" "$next" "$out" "$API" > "$WORK/$name.json" <<'PY'
import json, sys
name, mode, url, body, items, next_field, out, api = sys.argv[1:]
spec = {
  "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline", "metadata": {"name": name},
  "spec": {
    "source": {
      "type": "http_api", "url": url, "method": "POST", "body": body,
      "auth": {
        "token_url": api + "/oauth/token", "method": "POST",
        "body": "grant_type=client_credentials&client_id=${MESA_CLIENT_ID}&client_secret=${MESA_CLIENT_SECRET}",
        "token_field": "access_token", "expires_in_field": "expires_in",
      },
      "response": {"format": "json", "items": items, "key": "id"},
      "pagination": ({"mode": mode, "start": 1, "size": 2, "max_pages": 10}
                     if mode == "page" else
                     {"mode": mode, "size": 2, "next": next_field, "initial_cursor": "", "max_pages": 10}),
      "min_request_interval_ms": 150,
    },
    "topic": {"name": name + "-in"}, "transforms": [],
    "sink": {"type": "topic", "name": out},
  },
}
json.dump(spec, sys.stdout)
PY
}

# ---- 1. page mode, token refresh on 401, min request interval ------------
make_spec api-page page "$API/api/page" '{"query":"items","page":{page},"size":{size}}' data.items "" api-page-out
MESA_CLIENT_ID=test-client MESA_CLIENT_SECRET=test-secret \
  "$EXE" pipeline run --data-dir "$WORK/d1" --spec "$WORK/api-page.json" \
  > "$WORK/page.out" 2> "$WORK/page.err" ||
  { cat "$WORK/page.err"; fail "1: page-mode http_api run failed"; }
"$EXE" consume --topic api-page-out --from 0 --data-dir "$WORK/d1" \
  > "$WORK/page.rows" 2> "$WORK/page.consume.err" ||
  { cat "$WORK/page.consume.err"; fail "1: consuming page-mode output failed"; }
[ "$(wc -l < "$WORK/page.rows" | tr -d ' ')" -eq 3 ] ||
  { cat "$WORK/page.rows"; fail "1: expected 3 records from two page-mode pages"; }
KEYS="$(cut -f3 "$WORK/page.rows" | tr '\n' ' ' | sed 's/ *$//')"
[ "$KEYS" = "a b c" ] || { cat "$WORK/page.rows"; fail "1: keys should be a b c, got [$KEYS]"; }
grep -q '"id":"a"' "$WORK/page.rows" && grep -q '"id":"c"' "$WORK/page.rows" ||
  { cat "$WORK/page.rows"; fail "1: JSON item values were not preserved"; }
python3 - "$WORK/api.jsonl" <<'PY' || fail "1: fixture requests did not prove token acquisition + refresh + POST + pacing"
import json, sys
entries = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
tokens = [e for e in entries if e["path"] == "/oauth/token"]
pages = [e for e in entries if e["path"] == "/api/page"]
assert len(tokens) == 2, ("expected 2 token requests (initial + 401 refresh)", tokens)
assert all(e.get("credentials_ok") and e["status"] == 200 for e in tokens), tokens
assert all(e["content_type"].startswith("application/x-www-form-urlencoded") for e in tokens), tokens
assert len(pages) == 3, ("expected page1 + page2 401 + page2 retry", pages)
assert [e.get("page") for e in pages] == [1, 2, 2], pages
assert [e["status"] for e in pages] == [200, 401, 200], pages
assert all(e["content_type"].startswith("application/json") for e in pages), pages
assert pages[0]["time"] - pages[0]["time"] >= 0.0
assert pages[1]["time"] - pages[0]["time"] >= 0.12, ("minimum request interval was not enforced", pages[:2])
PY
pass "1. page mode: token fetched, POST body {page}/{size}, JSON data.items, 401 refresh, pacing and keys a,b,c"

# ---- 2. cursor mode: response next token drives the next POST body --------
make_spec api-cursor cursor "$API/api/cursor" '{"cursor":"{cursor}","size":{size}}' items next api-cursor-out
MESA_CLIENT_ID=test-client MESA_CLIENT_SECRET=test-secret \
  "$EXE" pipeline run --data-dir "$WORK/d2" --spec "$WORK/api-cursor.json" \
  > "$WORK/cursor.out" 2> "$WORK/cursor.err" ||
  { cat "$WORK/cursor.err"; fail "2: cursor-mode http_api run failed"; }
"$EXE" consume --topic api-cursor-out --from 0 --data-dir "$WORK/d2" \
  > "$WORK/cursor.rows" 2> "$WORK/cursor.consume.err" ||
  { cat "$WORK/cursor.consume.err"; fail "2: consuming cursor-mode output failed"; }
[ "$(wc -l < "$WORK/cursor.rows" | tr -d ' ')" -eq 3 ] ||
  { cat "$WORK/cursor.rows"; fail "2: expected 3 records from two cursor pages"; }
KEYS="$(cut -f3 "$WORK/cursor.rows" | tr '\n' ' ' | sed 's/ *$//')"
[ "$KEYS" = "a b c" ] || { cat "$WORK/cursor.rows"; fail "2: cursor-mode keys should be a b c, got [$KEYS]"; }
python3 - "$WORK/api.jsonl" <<'PY' || fail "2: cursor-mode requests were not two pages with an empty next token"
import json, sys
entries = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
cursor_requests = [e for e in entries if e["path"] == "/api/cursor"]
assert [e.get("cursor") for e in cursor_requests] == ["", "p2", "p2"], cursor_requests
assert [e["status"] for e in cursor_requests] == [200, 401, 200], cursor_requests
PY
pass "2. cursor mode: response next token drove {cursor} into the next POST and both pages produced keys a,b,c"

echo "E2E-P163-HTTP-API-SOURCE: $PASS passed"
