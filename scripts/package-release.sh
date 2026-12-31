#!/bin/bash
# Package one versioned, self-describing release archive.
#
#   scripts/package-release.sh [--out DIR] [--binary PATH] [--sign-key PEM]
#
# Output: <out>/moonflux-<version>-<os>-<arch>.tar.gz (+ .sha256, and .sig when
# --sign-key is given). The signature is a detached SHA-256 RSA/ECDSA
# signature (`openssl dgst -sha256 -sign`) over the archive bytes.
# Archive layout (what scripts/install-release.sh consumes):
#   bin/moonflux-bin           the native CLI
#   operators/<pkg>/<artifact> all operator-*.wasm modules, in the same
#                              <pkg>/<artifact> layout MOONFLUX_OPERATORS_DIR reads
#   lib/libwasmtime.*          present when MOONFLUX_WASMTIME_LIB pointed at a
#                              runtime library; the installed wrapper prefers
#                              this copy over a system library
#   VERSION                    the release version
#
# Without --binary the native release build is compiled
# (`moon build --target native --release`). The built binary must report the
# same version as the repository VERSION file or packaging fails.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
OUT="$ROOT/dist"
BINARY=""
SIGN_KEY=""
while [ $# -gt 0 ]; do
  case "$1" in
    --out) OUT="$2"; shift 2 ;;
    --binary) BINARY="$2"; shift 2 ;;
    --sign-key) SIGN_KEY="$2"; shift 2 ;;
    *) echo "package-release: unknown argument $1" >&2; exit 2 ;;
  esac
done

VERSION="$(tr -d '[:space:]' < VERSION)"
[ -n "$VERSION" ] || { echo "package-release: VERSION is empty" >&2; exit 1; }
if [ -z "$BINARY" ]; then
  moon build --target native --release >/dev/null
  BINARY="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
fi
[ -x "$BINARY" ] || { echo "package-release: binary not executable: $BINARY" >&2; exit 1; }
REPORTED="$("$BINARY" version)"
[ "$REPORTED" = "moonflux $VERSION" ] || {
  echo "package-release: binary reports '$REPORTED' but VERSION is '$VERSION'" >&2
  exit 1
}

"$ROOT/scripts/build-operators.sh" >/dev/null 2>&1 || {
  echo "package-release: scripts/build-operators.sh failed" >&2
  exit 1
}

STAGE="$(mktemp -d /tmp/moonflux-release.XXXXXX)"
trap 'rm -rf "$STAGE"' EXIT
mkdir -p "$STAGE/bin" "$STAGE/operators"
cp "$BINARY" "$STAGE/bin/moonflux-bin"
cp VERSION "$STAGE/VERSION"
shopt -s nullglob
copied=0
for wasm in "$ROOT"/_build/wasm/debug/build/apps/operator-*/operator-*.wasm; do
  pkg="$(basename "$(dirname "$wasm")")"
  mkdir -p "$STAGE/operators/$pkg"
  cp "$wasm" "$STAGE/operators/$pkg/"
  copied=$((copied + 1))
done
[ "$copied" -gt 0 ] || { echo "package-release: no operator wasm artifacts found" >&2; exit 1; }

TAR_ITEMS=(bin operators VERSION)
if [ -n "${MOONFLUX_WASMTIME_LIB:-}" ]; then
  [ -f "$MOONFLUX_WASMTIME_LIB" ] || {
    echo "package-release: MOONFLUX_WASMTIME_LIB is not a file: $MOONFLUX_WASMTIME_LIB" >&2
    exit 1
  }
  mkdir -p "$STAGE/lib"
  cp "$MOONFLUX_WASMTIME_LIB" "$STAGE/lib/"
  TAR_ITEMS+=(lib)
fi

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m)"
mkdir -p "$OUT"
NAME="moonflux-$VERSION-$OS-$ARCH.tar.gz"
tar -czf "$OUT/$NAME" -C "$STAGE" "${TAR_ITEMS[@]}"
if command -v sha256sum >/dev/null 2>&1; then
  (cd "$OUT" && sha256sum "$NAME" > "$NAME.sha256")
else
  (cd "$OUT" && shasum -a 256 "$NAME" > "$NAME.sha256")
fi
if [ -n "$SIGN_KEY" ]; then
  [ -f "$SIGN_KEY" ] || { echo "package-release: signing key not found: $SIGN_KEY" >&2; exit 1; }
  command -v openssl > /dev/null 2>&1 || {
    echo "package-release: --sign-key needs the openssl command" >&2
    exit 1
  }
  openssl dgst -sha256 -sign "$SIGN_KEY" -out "$OUT/$NAME.sig" "$OUT/$NAME" ||
    { echo "package-release: signing failed for $OUT/$NAME" >&2; exit 1; }
fi
echo "$OUT/$NAME"
