#!/bin/bash
# Install, upgrade, roll back and inspect versioned moonflux release archives.
#
#   scripts/install-release.sh install|upgrade --prefix DIR --archive FILE [--sha256 FILE] [--verify-key PEM [--signature FILE]]
#   scripts/install-release.sh rollback --prefix DIR
#   scripts/install-release.sh status --prefix DIR
#
# Layout under the prefix:
#   releases/<version>/bin/moonflux-bin
#   releases/<version>/operators/<pkg>/<artifact>
#   releases/<version>/VERSION
#   current -> releases/<version>      (atomic switch; the old tree is kept)
#   previous-version                   (one-step rollback target)
#   bin/moonflux                       (stable wrapper: sets version file and
#                                       MOONFLUX_OPERATORS_DIR, then execs current)
#
# `install` and `upgrade` are the same operation; upgrade additionally refuses
# to replace an already-installed version without --force, so a rebuild cannot
# silently masquerade as the version that was running.
set -euo pipefail

ACTION="${1:-}"; shift || true
PREFIX=""
ARCHIVE=""
SHA_FILE=""
SIGNATURE=""
VERIFY_KEY=""
FORCE=0
while [ $# -gt 0 ]; do
  case "$1" in
    --prefix) PREFIX="$2"; shift 2 ;;
    --archive) ARCHIVE="$2"; shift 2 ;;
    --sha256) SHA_FILE="$2"; shift 2 ;;
    --verify-key) VERIFY_KEY="$2"; shift 2 ;;
    --signature) SIGNATURE="$2"; shift 2 ;;
    --force) FORCE=1; shift ;;
    *) echo "install-release: unknown argument $1" >&2; exit 2 ;;
  esac
done
[ -n "$PREFIX" ] || { echo "install-release: --prefix is required" >&2; exit 2; }

sha256_of() { # file
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

write_wrapper() {
  mkdir -p "$PREFIX/bin"
  cat > "$PREFIX/bin/moonflux" <<'WRAP'
#!/bin/sh
PREFIX="$(cd "$(dirname "$0")/.." && pwd)"
export MOONFLUX_VERSION_FILE="${MOONFLUX_VERSION_FILE:-$PREFIX/current/VERSION}"
export MOONFLUX_OPERATORS_DIR="${MOONFLUX_OPERATORS_DIR:-$PREFIX/current/operators}"
# A release may bundle libwasmtime; use it unless the caller chose a library.
if [ -z "${MOONFLUX_WASMTIME_LIB:-}" ] && [ -d "$PREFIX/current/lib" ]; then
  for _mf_lib in "$PREFIX/current/lib"/libwasmtime.*; do
    if [ -f "$_mf_lib" ]; then
      export MOONFLUX_WASMTIME_LIB="$_mf_lib"
      break
    fi
  done
fi
exec "$PREFIX/current/bin/moonflux-bin" "$@"
WRAP
  chmod +x "$PREFIX/bin/moonflux"
}

switch_current() { # version
  ln -sfn "releases/$1" "$PREFIX/current"
}
current_version() {
  if [ -L "$PREFIX/current" ]; then
    basename "$(readlink "$PREFIX/current")"
  fi
}

case "$ACTION" in
  install|upgrade)
    [ -n "$ARCHIVE" ] || { echo "install-release: --archive is required" >&2; exit 2; }
    [ -f "$ARCHIVE" ] || { echo "install-release: archive not found: $ARCHIVE" >&2; exit 1; }
    if [ -z "$SHA_FILE" ] && [ -f "$ARCHIVE.sha256" ]; then
      SHA_FILE="$ARCHIVE.sha256"
    fi
    if [ -n "$SHA_FILE" ]; then
      [ -f "$SHA_FILE" ] || { echo "install-release: sha256 file not found: $SHA_FILE" >&2; exit 1; }
      want="$(awk '{print $1}' "$SHA_FILE")"
      got="$(sha256_of "$ARCHIVE")"
      [ "$want" = "$got" ] || {
        echo "install-release: checksum mismatch for $ARCHIVE (want $want, got $got)" >&2
        exit 1
      }
    else
      echo "install-release: warning: no sha256 supplied or alongside archive" >&2
    fi
    if [ -n "$VERIFY_KEY" ]; then
      [ -f "$VERIFY_KEY" ] || { echo "install-release: verify key not found: $VERIFY_KEY" >&2; exit 1; }
      command -v openssl > /dev/null 2>&1 || {
        echo "install-release: --verify-key needs the openssl command" >&2
        exit 1
      }
      if [ -z "$SIGNATURE" ]; then
        SIGNATURE="$ARCHIVE.sig"
      fi
      [ -f "$SIGNATURE" ] || {
        echo "install-release: signature not found: $SIGNATURE (a signed release is required when --verify-key is given)" >&2
        exit 1
      }
      if ! openssl dgst -sha256 -verify "$VERIFY_KEY" -signature "$SIGNATURE" "$ARCHIVE" > /dev/null 2>&1; then
        echo "install-release: signature verification failed for $ARCHIVE" >&2
        exit 1
      fi
      echo "signature verified for $ARCHIVE"
    elif [ -f "$ARCHIVE.sig" ]; then
      echo "install-release: warning: $ARCHIVE has a .sig but no --verify-key was given; the signature was NOT checked" >&2
    fi
    mkdir -p "$PREFIX/releases"
    TMP="$(mktemp -d "$PREFIX/releases/.install.XXXXXX")"
    trap 'rm -rf "$TMP"' EXIT
    tar -xzf "$ARCHIVE" -C "$TMP"
    [ -x "$TMP/bin/moonflux-bin" ] || { echo "install-release: archive has no bin/moonflux-bin" >&2; exit 1; }
    [ -f "$TMP/VERSION" ] || { echo "install-release: archive has no VERSION" >&2; exit 1; }
    VERSION="$(tr -d '[:space:]' < "$TMP/VERSION")"
    [ -n "$VERSION" ] || { echo "install-release: archive VERSION is empty" >&2; exit 1; }
    OLD="$(current_version)"
    if [ -e "$PREFIX/releases/$VERSION" ] && [ "$FORCE" != "1" ]; then
      echo "install-release: release $VERSION is already installed (use --force to replace)" >&2
      exit 1
    fi
    if [ -e "$PREFIX/releases/$VERSION" ]; then
      rm -rf "$PREFIX/releases/$VERSION"
    fi
    mv "$TMP" "$PREFIX/releases/$VERSION"
    trap - EXIT
    write_wrapper
    if [ -n "$OLD" ] && [ "$OLD" != "$VERSION" ]; then
      echo "$OLD" > "$PREFIX/previous-version"
    fi
    switch_current "$VERSION"
    echo "installed moonflux $VERSION at $PREFIX (current -> releases/$VERSION)"
    ;;
  rollback)
    [ -f "$PREFIX/previous-version" ] || { echo "install-release: no previous-version recorded" >&2; exit 1; }
    PREV="$(tr -d '[:space:]' < "$PREFIX/previous-version")"
    [ -e "$PREFIX/releases/$PREV" ] || { echo "install-release: release $PREV is missing" >&2; exit 1; }
    CUR="$(current_version)"
    [ -n "$CUR" ] || { echo "install-release: no current release" >&2; exit 1; }
    switch_current "$PREV"
    echo "$CUR" > "$PREFIX/previous-version"
    echo "rolled back moonflux from $CUR to $PREV (current -> releases/$PREV)"
    ;;
  status)
    CUR="$(current_version)"
    echo "current: ${CUR:-none}"
    PREV="$(cat "$PREFIX/previous-version" 2>/dev/null || true)"
    echo "previous: ${PREV:-none}"
    if [ -x "$PREFIX/bin/moonflux" ]; then
      "$PREFIX/bin/moonflux" version
    fi
    ;;
  *)
    echo "usage: install-release.sh install|upgrade|rollback|status --prefix DIR ..." >&2
    exit 2
    ;;
esac
