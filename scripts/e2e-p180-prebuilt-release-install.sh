#!/bin/bash
# E2E-P180-PREBUILT-RELEASE-INSTALL: the no-toolchain distribution path.
#
# MoonBit's registry is a source registry (moon install compiles on the
# target); the prebuilt path is a GitHub Release archive plus
# scripts/install-from-release.sh. This gate exercises that path offline:
#   1. package-release bundles libwasmtime and produces the release archive
#   2. the one-line installer fetches the archive + sha256 over HTTP, verifies
#      it, and installs a working CLI (explicit version)
#   3. the same installer resolves the latest tag through a releases API
#   4. a tampered archive is refused by the checksum, leaving no install
#   5. the installed wrapper uses the bundled wasmtime and a wasm operator runs
#      with MOONFLUX_WASMTIME_LIB / MOONFLUX_OPERATORS_DIR unset
#
# Everything external is a local HTTP server; no GitHub or MoonBit registry
# access is needed. The MoonBit toolchain is only required to PACKAGE, never
# to install or run.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || { echo "missing $EXE (run: moon build --target native)" >&2; exit 1; }
WORK="$(mktemp -d /tmp/moonflux-p180.XXXXXX)"
HTTP_PID=""
cleanup() {
  [ -n "$HTTP_PID" ] && { kill "$HTTP_PID" 2>/dev/null; wait "$HTTP_PID" 2>/dev/null; }
  rm -rf "$WORK"
}
trap cleanup EXIT INT TERM
PASS=0
fail() { echo "E2E-P180-PREBUILT-RELEASE-INSTALL FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P180-PREBUILT-RELEASE-INSTALL PASS: $*"; PASS=$((PASS + 1)); }

LIB=""
for candidate in "${MOONFLUX_WASMTIME_LIB:-}" \
  /usr/local/lib/libwasmtime.so /usr/local/lib/libwasmtime.dylib \
  /opt/homebrew/lib/libwasmtime.dylib; do
  if [ -n "$candidate" ] && [ -f "$candidate" ]; then
    LIB="$candidate"
    break
  fi
done
[ -n "$LIB" ] || fail "no libwasmtime runtime library found (this gate verifies the bundled-lib release path)"

# ---- 1. package with the bundled runtime library -----------------------
MOONFLUX_WASMTIME_LIB="$LIB" scripts/package-release.sh --binary "$EXE" --out "$WORK/dist" \
  > "$WORK/pkg.out" 2> "$WORK/pkg.err" || { cat "$WORK/pkg.err"; fail "1: package-release failed"; }
ARCHIVE="$(tail -n 1 "$WORK/pkg.out")"
[ -f "$ARCHIVE" ] || fail "1: package-release did not print the archive path"
VERSION="$(tr -d '[:space:]' < VERSION)"
tar -tzf "$ARCHIVE" | grep -q '^bin/moonflux-bin$' || fail "1: archive lacks bin/moonflux-bin"
tar -tzf "$ARCHIVE" | grep -q '^operators/operator-upper/operator-upper.wasm$' || fail "1: archive lacks operators"
tar -tzf "$ARCHIVE" | grep -q '^lib/libwasmtime\.' || fail "1: archive does not bundle libwasmtime"
tar -tzf "$ARCHIVE" | grep -q '^VERSION$' || fail "1: archive lacks VERSION"
pass "1. package-release bundles libwasmtime with the binary, operators and VERSION"

# local GitHub-Releases stand-in
cp scripts/install-release.sh "$WORK/dist/install-release.sh"
printf '{"tag_name":"v%s"}\n' "$VERSION" > "$WORK/dist/latest.json"
PORT="$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"
python3 -m http.server "$PORT" --bind 127.0.0.1 --directory "$WORK/dist" \
  > "$WORK/http.log" 2>&1 &
HTTP_PID=$!
BASE="http://127.0.0.1:$PORT"
ready=0
for _ in $(seq 1 100); do
  if curl -fsS "$BASE/latest.json" >/dev/null 2>&1; then ready=1; break; fi
  sleep 0.1
done
[ "$ready" = "1" ] || { cat "$WORK/http.log"; fail "local release server did not start"; }

# ---- 2. explicit-version one-line install ------------------------------
PREFIX1="$WORK/prefix-explicit"
env -u MOONFLUX_WASMTIME_LIB -u MOONFLUX_OPERATORS_DIR \
  MOONFLUX_VERSION="$VERSION" MOONFLUX_PREFIX="$PREFIX1" \
  MOONFLUX_RELEASE_BASE="$BASE" MOONFLUX_INSTALLER_URL="$BASE/install-release.sh" \
  sh scripts/install-from-release.sh > "$WORK/install1.out" 2>&1 ||
  { cat "$WORK/install1.out"; fail "2: install-from-release failed"; }
[ -x "$PREFIX1/bin/moonflux" ] || fail "2: one-line install did not create the wrapper"
GOT="$(env -u MOONFLUX_WASMTIME_LIB -u MOONFLUX_OPERATORS_DIR "$PREFIX1/bin/moonflux" version 2>&1)"
[ "$GOT" = "moonflux $VERSION" ] || fail "2: installed wrapper reports '$GOT'"
pass "2. the one-line installer downloads, checksum-verifies and installs moonflux $VERSION"

# ---- 3. latest-tag resolution ------------------------------------------
PREFIX2="$WORK/prefix-latest"
env -u MOONFLUX_WASMTIME_LIB -u MOONFLUX_OPERATORS_DIR -u MOONFLUX_VERSION \
  MOONFLUX_PREFIX="$PREFIX2" MOONFLUX_RELEASES_API="$BASE/latest.json" \
  MOONFLUX_RELEASE_BASE="$BASE" MOONFLUX_INSTALLER_URL="$BASE/install-release.sh" \
  sh scripts/install-from-release.sh > "$WORK/install2.out" 2>&1 ||
  { cat "$WORK/install2.out"; fail "3: latest-tag install failed"; }
GOT="$(env -u MOONFLUX_WASMTIME_LIB -u MOONFLUX_OPERATORS_DIR "$PREFIX2/bin/moonflux" version 2>&1)"
[ "$GOT" = "moonflux $VERSION" ] || fail "3: latest-tag install reports '$GOT'"
pass "3. without MOONFLUX_VERSION the installer resolves the latest release tag"

# ---- 4. tampered archive is refused ------------------------------------
cp "$WORK/dist/$(basename "$ARCHIVE")" "$WORK/archive.good"
printf 'x' >> "$WORK/dist/$(basename "$ARCHIVE")"
PREFIX3="$WORK/prefix-tampered"
if env -u MOONFLUX_WASMTIME_LIB -u MOONFLUX_OPERATORS_DIR \
  MOONFLUX_VERSION="$VERSION" MOONFLUX_PREFIX="$PREFIX3" \
  MOONFLUX_RELEASE_BASE="$BASE" MOONFLUX_INSTALLER_URL="$BASE/install-release.sh" \
  sh scripts/install-from-release.sh > "$WORK/install3.out" 2>&1; then
  fail "4: a tampered archive was installed"
fi
grep -q "checksum mismatch" "$WORK/install3.out" || { cat "$WORK/install3.out"; fail "4: refusal lacks the checksum reason"; }
[ ! -e "$PREFIX3/releases/$VERSION" ] || fail "4: a tampered archive left an installed release"
mv "$WORK/archive.good" "$WORK/dist/$(basename "$ARCHIVE")"
pass "4. the installer refuses an archive whose SHA-256 does not match"

# ---- 5. bundled libwasmtime + wasm operator with a clean environment ---
grep -q 'MOONFLUX_WASMTIME_LIB' "$PREFIX1/bin/moonflux" ||
  fail "5: installed wrapper does not wire the bundled wasmtime"
(cd "$WORK" && env -u MOONFLUX_WASMTIME_LIB -u MOONFLUX_OPERATORS_DIR \
  "$PREFIX1/bin/moonflux" operator list > "$WORK/list1.out" 2>&1) ||
  { cat "$WORK/list1.out"; fail "5: installed operator list failed"; }
grep -q "operator-upper	builtin" "$WORK/list1.out" ||
  { cat "$WORK/list1.out"; fail "5: installed list does not report the native builtin"; }
grep -q "operator-fixture	ok" "$WORK/list1.out" ||
  { cat "$WORK/list1.out"; fail "5: installed list does not verify the bundled wasm/operator path"; }
printf 'hello from wasm\n' > "$WORK/in.txt"
WASM_MODULE="$PREFIX1/current/operators/operator-upper/operator-upper.wasm"
cat > "$WORK/wasm.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": { "name": "prebuilt-wasm" },
  "spec": {
    "source": { "type": "file", "path": "$WORK/in.txt" },
    "transforms": [ { "type": "wasm", "module": "$WASM_MODULE", "config": {} } ],
    "topic": { "name": "prebuilt-wasm-in" },
    "sink": { "type": "stdout" }
  }
}
JSON
(cd "$WORK" && env -u MOONFLUX_WASMTIME_LIB -u MOONFLUX_OPERATORS_DIR \
  "$PREFIX1/bin/moonflux" pipeline run --spec "$WORK/wasm.json" --data-dir "$WORK/d-wasm" \
  > "$WORK/wasm.out" 2> "$WORK/wasm.err") ||
  { cat "$WORK/wasm.err"; fail "5: bundled wasmtime did not run a wasm operator"; }
grep -q 'HELLO FROM WASM' "$WORK/wasm.out" ||
  { cat "$WORK/wasm.out"; fail "5: wasm operator output is wrong"; }
pass "5. the installed wrapper uses the bundled libwasmtime and runs a wasm operator with a clean environment"

echo "E2E-P180-PREBUILT-RELEASE-INSTALL: $PASS passed"
