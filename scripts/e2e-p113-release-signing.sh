#!/bin/bash
# E2E-P113-RELEASE-SIGNING: detached release signatures and verified installs.
#
# The release-engineering gap listed signing alongside checksums. A checksum
# and the archive next to it prove integrity, not who produced the release:
# anyone who can replace the archive can replace its .sha256 too. This gate
# adds the missing authenticity step and pins the refusals:
#
#   1. package-release.sh --sign-key writes a detached .sig; install with
#      --verify-key installs and the wrapper reports the version.
#   2. a different public key is refused by name (the archive is intact, the
#      signer is not the trusted one).
#   3. a missing .sig is refused when verification was requested.
#   4. a corrupted .sig is refused by name.
#   5. an unsigned release is still installable (signing is opt-in), but a
#      present .sig without --verify-key is announced as NOT checked.
#   6. a missing signing-key file is refused at packaging time.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p113.XXXXXX)"
PASS=0

fail() { echo "E2E-P113-RELEASE-SIGNING FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P113-RELEASE-SIGNING PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v openssl > /dev/null 2>&1 || { echo "openssl is required for the signing gate" >&2; exit 1; }

# Two key pairs: the trusted one and one the releases were not signed with.
openssl genrsa -out "$WORK/key.pem" 2048 2>/dev/null || fail "could not generate the signing key"
openssl rsa -in "$WORK/key.pem" -pubout -out "$WORK/pub.pem" 2>/dev/null || fail "could not derive the public key"
openssl genrsa -out "$WORK/other-key.pem" 2048 2>/dev/null || fail "could not generate the second signing key"
openssl rsa -in "$WORK/other-key.pem" -pubout -out "$WORK/other-pub.pem" 2>/dev/null ||
  fail "could not derive the second public key"

# ---- 1. signed package + verified install -------------------------------
ARCHIVE="$(scripts/package-release.sh --binary "$EXE" --out "$WORK/dist" \
  --sign-key "$WORK/key.pem" 2> "$WORK/package.err")" ||
  { cat "$WORK/package.err" >&2; fail "1: signed package-release failed"; }
[ -f "$ARCHIVE" ] || fail "1: package-release did not print an archive path"
[ -f "$ARCHIVE.sha256" ] || fail "1: signed package has no .sha256"
[ -s "$ARCHIVE.sig" ] || { cat "$WORK/package.err" >&2; fail "1: signed package has no non-empty .sig"; }
scripts/install-release.sh install --prefix "$WORK/prefix" --archive "$ARCHIVE" \
  --sha256 "$ARCHIVE.sha256" --verify-key "$WORK/pub.pem" \
  > "$WORK/install.out" 2>&1 || { cat "$WORK/install.out" >&2; fail "1: verified install failed"; }
grep -q "signature verified" "$WORK/install.out" ||
  { cat "$WORK/install.out"; fail "1: install did not report the verified signature"; }
VERSION="$(tr -d '[:space:]' < VERSION)"
GOT="$("$WORK/prefix/bin/moonflux" version 2>&1)" || { echo "$GOT" >&2; fail "1: installed wrapper failed"; }
[ "$GOT" = "moonflux $VERSION" ] || fail "1: wrapper reports '$GOT', expected 'moonflux $VERSION'"
pass "1. a signed archive installs with --verify-key and the signature is reported"

# ---- 2. the wrong trust anchor is refused --------------------------------
if scripts/install-release.sh install --prefix "$WORK/badkey" --archive "$ARCHIVE" \
  --sha256 "$ARCHIVE.sha256" --verify-key "$WORK/other-pub.pem" \
  > "$WORK/badkey.out" 2>&1; then
  fail "2: an archive signed by another key was installed"
fi
grep -q "signature verification failed" "$WORK/badkey.out" ||
  { cat "$WORK/badkey.out" >&2; fail "2: the refusal does not name the failed signature"; }
[ ! -e "$WORK/badkey/current" ] || fail "2: a refused install still switched current"
pass "2. the wrong public key is refused by name and nothing is installed"

# ---- 3. a missing signature is refused when verification is requested ----
mkdir -p "$WORK/nosig"
cp "$ARCHIVE" "$ARCHIVE.sha256" "$WORK/nosig/"
if scripts/install-release.sh install --prefix "$WORK/nosig-prefix" \
  --archive "$WORK/nosig/$(basename "$ARCHIVE")" --verify-key "$WORK/pub.pem" \
  > "$WORK/nosig.out" 2>&1; then
  fail "3: a release with no signature was installed under --verify-key"
fi
grep -q "signature not found" "$WORK/nosig.out" ||
  { cat "$WORK/nosig.out" >&2; fail "3: the refusal does not name the missing signature"; }
pass "3. a missing .sig is refused by name when verification was requested"

# ---- 4. a corrupted signature is refused ---------------------------------
mkdir -p "$WORK/badsig"
cp "$ARCHIVE" "$ARCHIVE.sha256" "$WORK/badsig/"
printf 'not-a-signature\n' > "$WORK/badsig/$(basename "$ARCHIVE").sig"
if scripts/install-release.sh install --prefix "$WORK/badsig-prefix" \
  --archive "$WORK/badsig/$(basename "$ARCHIVE")" --verify-key "$WORK/pub.pem" \
  > "$WORK/badsig.out" 2>&1; then
  fail "4: a corrupted signature was accepted"
fi
grep -q "signature verification failed" "$WORK/badsig.out" ||
  { cat "$WORK/badsig.out" >&2; fail "4: the refusal does not name the failed signature"; }
pass "4. a corrupted .sig is refused by name"

# ---- 5. a present signature without --verify-key is announced, not hidden -
scripts/install-release.sh install --prefix "$WORK/unchecked" --archive "$ARCHIVE" \
  --sha256 "$ARCHIVE.sha256" > "$WORK/unchecked.out" 2>&1 ||
  { cat "$WORK/unchecked.out" >&2; fail "5: an unsigned/keys-omitted install was refused"; }
grep -q "NOT checked" "$WORK/unchecked.out" ||
  { cat "$WORK/unchecked.out"; fail "5: a present .sig was silently ignored without --verify-key"; }
pass "5. signing is opt-in; a present .sig without --verify-key is announced as not checked"

# ---- 6. a missing signing key is refused at packaging time --------------
if scripts/package-release.sh --binary "$EXE" --out "$WORK/dist-bad" \
  --sign-key "$WORK/does-not-exist.pem" > "$WORK/badkey-package.out" 2>&1; then
  fail "6: packaging accepted a missing signing key"
fi
grep -q "signing key not found" "$WORK/badkey-package.out" ||
  { cat "$WORK/badkey-package.out" >&2; fail "6: the packaging refusal does not name the missing key"; }
pass "6. a missing signing key is refused by name at packaging time"

echo "E2E-P113-RELEASE-SIGNING: $PASS passed"
