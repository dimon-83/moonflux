#!/bin/sh
# One-line installer for the PREBUILT moonflux release archives.
#
#   curl -fsSL https://raw.githubusercontent.com/dimon-83/moonflux/main/scripts/install-from-release.sh | sh
#
# Unlike `moon install dimon-83/moonflux/apps/moonflux` (which is the
# MoonBit source-registry path and compiles the CLI on the target machine),
# this downloads a platform archive built by .github/workflows/release.yml,
# verifies its SHA-256, and installs it under $MOONFLUX_PREFIX (default
# $HOME/.moonflux). No MoonBit toolchain or C compiler is needed on the
# target machine.
#
# Environment:
#   MOONFLUX_VERSION=0.1.2    install a specific release (default: latest)
#   MOONFLUX_PREFIX=DIR       install prefix (default: $HOME/.moonflux)
#   MOONFLUX_REPO=owner/repo  release repository (default: dimon-83/moonflux)
#   MOONFLUX_RELEASE_BASE=URL override the asset base URL (local tests)
#   MOONFLUX_INSTALLER_URL=URL override the installer script URL (local tests)
#   MOONFLUX_RELEASES_API=URL override the latest-release API URL (local tests)
set -eu

REPO="${MOONFLUX_REPO:-dimon-83/moonflux}"
PREFIX="${MOONFLUX_PREFIX:-$HOME/.moonflux}"

command -v curl >/dev/null 2>&1 || {
  echo "moonflux install: curl is required" >&2
  exit 1
}
command -v bash >/dev/null 2>&1 || {
  echo "moonflux install: bash is required to run the release installer" >&2
  exit 1
}

if [ -n "${MOONFLUX_VERSION:-}" ]; then
  VERSION="${MOONFLUX_VERSION#v}"
  TAG="v$VERSION"
else
  RELEASES_API="${MOONFLUX_RELEASES_API:-https://api.github.com/repos/$REPO/releases/latest}"
  JSON="$(curl -fsSL "$RELEASES_API")" || {
    echo "moonflux install: cannot read the latest release of $REPO" >&2
    exit 1
  }
  TAG="$(printf '%s\n' "$JSON" |
    sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' |
    head -n 1)"
  [ -n "$TAG" ] || {
    echo "moonflux install: no published release found for $REPO" >&2
    exit 1
  }
  VERSION="${TAG#v}"
fi

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m)"
case "$OS-$ARCH" in
  linux-x86_64|darwin-arm64) ;;
  *)
    echo "moonflux install: no prebuilt archive for $OS-$ARCH (published: linux-x86_64, darwin-arm64)" >&2
    echo "  source install (needs the MoonBit toolchain): moon install $REPO/apps/moonflux" >&2
    exit 1
    ;;
esac

ASSET="moonflux-$VERSION-$OS-$ARCH.tar.gz"
BASE="${MOONFLUX_RELEASE_BASE:-https://github.com/$REPO/releases/download/$TAG}"
BASE="${BASE%/}"
INSTALLER_URL="${MOONFLUX_INSTALLER_URL:-https://raw.githubusercontent.com/$REPO/$TAG/scripts/install-release.sh}"

TMP="$(mktemp -d "${TMPDIR:-/tmp}/moonflux-install.XXXXXX")"
cleanup() { rm -rf "$TMP"; }
trap cleanup EXIT INT TERM

if ! curl -fsSL -o "$TMP/$ASSET" "$BASE/$ASSET"; then
  echo "moonflux install: prebuilt archive not found: $BASE/$ASSET" >&2
  exit 1
fi
if ! curl -fsSL -o "$TMP/$ASSET.sha256" "$BASE/$ASSET.sha256"; then
  echo "moonflux install: checksum file not found: $BASE/$ASSET.sha256" >&2
  exit 1
fi
if ! curl -fsSL -o "$TMP/install-release.sh" "$INSTALLER_URL"; then
  echo "moonflux install: release installer not found: $INSTALLER_URL" >&2
  exit 1
fi

bash "$TMP/install-release.sh" install --prefix "$PREFIX" \
  --archive "$TMP/$ASSET" --sha256 "$TMP/$ASSET.sha256"

case ":$PATH:" in
  *":$PREFIX/bin:"*) ;;
  *) echo "moonflux install: add $PREFIX/bin to your PATH: export PATH=\"$PREFIX/bin:\$PATH\"" ;;
esac
