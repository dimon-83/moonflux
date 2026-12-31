#!/bin/bash
# E2E-P185-HTTP-CHUNKED-ARRAY: direct HTTP API access for chunked responses
# and positional array items (the two blockers found when connecting
# http_api to Tencent's web.ifzq.gtimg.cn qfqday endpoint).
#
# Covered:
#   1. HTTP: a Transfer-Encoding: chunked response with no Content-Length,
#      whose connection is deliberately kept open after the terminal chunk,
#      is decoded by framing; response.array_fields turns positional rows
#      into objects, array_number_fields coerces the numeric strings, key
#      is extracted after shaping, and mbel-record derives date_num.
#   2. HTTPS: the same chunked/array path over TLS with an explicit ca.
#   3. A truncated chunked response (no terminal chunk) fails closed with
#      the named error and emits no records.
#   4. HTTP callout shares the same chunked response reader and stops at
#      the terminal chunk on the kept-alive connection.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p185.XXXXXX)"
HTTP_PORT="${MOONFLUX_P185_HTTP_PORT:-20185}"
HTTPS_PORT="${MOONFLUX_P185_HTTPS_PORT:-20186}"
PASS=0
HTTP_PID=""
HTTPS_PID=""

fail() { echo "E2E-P185-HTTP-CHUNKED-ARRAY FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P185-HTTP-CHUNKED-ARRAY PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in "$HTTP_PID" "$HTTPS_PID"; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
  done
  for pid in "$HTTP_PID" "$HTTPS_PID"; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.2
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v python3 > /dev/null 2>&1 || fail "python3 is required for the fixture"
command -v openssl > /dev/null 2>&1 || fail "openssl is required for the TLS certificate"
for port in "$HTTP_PORT" "$HTTPS_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use"
  fi
done

# ---- certificate for 127.0.0.1 ------------------------------------------
cat > "$WORK/server.cnf" <<'CNF'
[req]
prompt = no
distinguished_name = dn
x509_extensions = v3
[dn]
CN = 127.0.0.1
[v3]
basicConstraints = critical,CA:TRUE
keyUsage = critical,digitalSignature,keyEncipherment,keyCertSign
extendedKeyUsage = serverAuth
subjectAltName = IP:127.0.0.1
CNF
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -config "$WORK/server.cnf" \
  -keyout "$WORK/server.key" -out "$WORK/server.crt" > /dev/null 2>&1 ||
  fail "could not mint the server certificate"

# ---- two chunked-only fixtures: plain HTTP and TLS -----------------------
python3 "$ROOT/scripts/chunked_http_fixture.py" --port "$HTTP_PORT" \
  --log "$WORK/http-requests.jsonl" > "$WORK/http-server.log" 2>&1 &
HTTP_PID=$!
python3 "$ROOT/scripts/chunked_http_fixture.py" --port "$HTTPS_PORT" \
  --log "$WORK/https-requests.jsonl" --tls-cert "$WORK/server.crt" \
  --tls-key "$WORK/server.key" > "$WORK/https-server.log" 2>&1 &
HTTPS_PID=$!
for _ in $(seq 1 100); do
  grep -q "chunked fixture on http://" "$WORK/http-server.log" 2>/dev/null &&
    grep -q "chunked fixture on https://" "$WORK/https-server.log" 2>/dev/null &&
    break
  sleep 0.1
done
grep -q "chunked fixture on http://" "$WORK/http-server.log" ||
  { cat "$WORK/http-server.log"; fail "the plain HTTP fixture did not start"; }
grep -q "chunked fixture on https://" "$WORK/https-server.log" ||
  { cat "$WORK/https-server.log"; fail "the HTTPS fixture did not start"; }

make_spec() { # out name url ca sink
  python3 - "$1" "$2" "$3" "$4" "$5" <<'PY'
import json, sys
out, name, url, ca, sink = sys.argv[1:]
source = {"type": "http_api", "url": url, "method": "GET"}
if ca:
    source["ca"] = ca
source["response"] = {
    "format": "json",
    "items": "data.sz002164.qfqday",
    "key": "date",
    "array_fields": ["date", "open", "close", "high", "low", "volume"],
    "array_number_fields": ["open", "close", "high", "low", "volume"],
}
spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": name},
    "spec": {
        "source": source,
        "transforms": [{
            "type": "mbel-record",
            "project": {
                "date": "payload.date",
                "date_num": "int(replace(payload.date, \"-\", \"\"))",
                "open": "payload.open",
                "close": "payload.close",
                "high": "payload.high",
                "low": "payload.low",
                "volume": "payload.volume",
            },
        }],
        "topic": {"name": name + "-in"},
        "sink": json.loads(sink),
    },
}
with open(out, "w", encoding="utf-8") as fh:
    json.dump(spec, fh, indent=2)
PY
}

check_rows() { # rows-file label
  python3 - "$1" "$2" <<'PY'
import json, sys
rows = [line.rstrip("\n").split("\t") for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
label = sys.argv[2]
want = [
    {"date": "2026-12-29", "date_num": 20261229, "open": 28.1, "close": 28.58,
     "high": 28.7, "low": 28.0, "volume": 12345},
    {"date": "2026-12-30", "date_num": 20261230, "open": 28.2, "close": 28.4,
     "high": 28.6, "low": 28.05, "volume": 23456},
    {"date": "2026-12-31", "date_num": 20261231, "open": 28.4, "close": 28.58,
     "high": 28.8, "low": 28.2, "volume": 34567},
]
keys = [r[2] for r in rows]
vals = [json.loads(r[3]) for r in rows]
assert keys == ["2026-12-29", "2026-12-30", "2026-12-31"], (label, "keys", keys)
assert vals == want, (label, "values", vals)
for v in vals:
    for field in ("open", "close", "high", "low", "volume", "date_num"):
        assert isinstance(v[field], (int, float)), (label, field, v[field])
print(f"{label}: 3 shaped rows with numeric OHLCV and derived date_num", file=sys.stderr)
PY
}

# ---- 1. plain HTTP chunked + kept-alive connection -----------------------
HTTP_URL="http://127.0.0.1:$HTTP_PORT/kline?code=sz002164"
make_spec "$WORK/http.json" "p185-http" "$HTTP_URL" "" \
  "{\"type\":\"topic\",\"name\":\"p185-http-out\"}"
MOONFLUX_HTTP_TIMEOUT_MS=5000 "$EXE" pipeline run --data-dir "$WORK/d-http" \
  --spec "$WORK/http.json" > "$WORK/http.run" 2> "$WORK/http.err" ||
  { tail -8 "$WORK/http.err" >&2; fail "1: plain HTTP chunked pipeline failed"; }
"$EXE" consume --data-dir "$WORK/d-http" --topic p185-http-out --from 0 \
  > "$WORK/http.rows" 2> "$WORK/http.consume.err" ||
  { tail -8 "$WORK/http.consume.err" >&2; fail "1: consuming HTTP output failed"; }
check_rows "$WORK/http.rows" "1" ||
  fail "1: plain HTTP chunked/array output is wrong"
python3 - "$WORK/http-requests.jsonl" <<'PY' || fail "1: the peer did not see a chunked request"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
assert rows, "no request reached the HTTP fixture"
assert any(r["path"].startswith("/kline") and r["chunked"] and r["held_open"]
           and not r["tls"] for r in rows), rows
PY
pass "1. HTTP chunked response over a kept-alive connection decoded; array_fields/number_fields shaped 3 rows and mbel-record projected them"

# ---- 2. HTTPS chunked + kept-alive connection ----------------------------
HTTPS_URL="https://127.0.0.1:$HTTPS_PORT/kline?code=sz002164"
make_spec "$WORK/https.json" "p185-https" "$HTTPS_URL" "$WORK/server.crt" \
  "{\"type\":\"topic\",\"name\":\"p185-https-out\"}"
"$EXE" pipeline run --data-dir "$WORK/d-https" --spec "$WORK/https.json" \
  > "$WORK/https.run" 2> "$WORK/https.err" ||
  { tail -8 "$WORK/https.err" >&2; fail "2: HTTPS chunked pipeline failed"; }
"$EXE" consume --data-dir "$WORK/d-https" --topic p185-https-out --from 0 \
  > "$WORK/https.rows" 2> "$WORK/https.consume.err" ||
  { tail -8 "$WORK/https.consume.err" >&2; fail "2: consuming HTTPS output failed"; }
check_rows "$WORK/https.rows" "2" ||
  fail "2: HTTPS chunked/array output is wrong"
python3 - "$WORK/https-requests.jsonl" <<'PY' || fail "2: the TLS peer did not see a chunked request"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
assert rows, "no request reached the HTTPS fixture"
assert any(r["path"].startswith("/kline") and r["chunked"] and r["held_open"]
           and r["tls"] for r in rows), rows
PY
pass "2. HTTPS chunked response over TLS with explicit ca decoded and produced the same 3 shaped rows"

# ---- 3. truncated chunked response fails closed --------------------------
TRUNC_URL="http://127.0.0.1:$HTTP_PORT/truncated"
make_spec "$WORK/truncated.json" "p185-truncated" "$TRUNC_URL" "" '{"type":"stdout"}'
if MOONFLUX_HTTP_TIMEOUT_MS=5000 "$EXE" pipeline run \
    --data-dir "$WORK/d-truncated" --spec "$WORK/truncated.json" \
    > "$WORK/truncated.out" 2> "$WORK/truncated.err"; then
  fail "3: a truncated chunked response was accepted"
fi
grep -q "missing terminal chunk" "$WORK/truncated.err" ||
  { tail -8 "$WORK/truncated.err" >&2; fail "3: truncated chunked refusal lacks its named reason"; }
[ ! -s "$WORK/truncated.out" ] ||
  fail "3: a failed chunked response still emitted records"
pass "3. a truncated chunked response is refused by name and emits no records"

# ---- 4. host-side callout decodes chunked and stops at the terminal chunk --
printf '%s\n' '{"probe":"callout"}' > "$WORK/callout.jsonl"
cat > "$WORK/callout.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p185-callout"},
 "spec":{
  "source":{"type":"file","path":"$WORK/callout.jsonl"},
  "topic":{"name":"p185-callout-in"},
  "transforms":[{"type":"callout","method":"GET","url":"$HTTP_URL","mode":"live","timeout_ms":2000}],
  "sink":{"type":"stdout"}}}
JSON
"$EXE" pipeline run --data-dir "$WORK/d-callout" --spec "$WORK/callout.json" \
  > "$WORK/callout.out" 2> "$WORK/callout.err" ||
  { tail -8 "$WORK/callout.err" >&2; fail "4: chunked callout failed"; }
python3 - "$WORK/callout.out" <<'PY' || fail "4: callout did not receive the decoded chunked body"
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8") if line.strip()]
assert len(rows) == 1, rows
doc = rows[0]
assert doc["data"]["sz002164"]["qfqday"][0][0] == "2026-12-29", doc
assert doc["data"]["sz002164"]["qfqday"][2][5] == "34567.000", doc
PY
pass "4. host-side callout decoded the chunked body and stopped at the terminal chunk"

echo "E2E-P185-HTTP-CHUNKED-ARRAY: $PASS passed"
