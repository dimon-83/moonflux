#!/bin/bash
# E2E-P98-RELEASE-INSTALL: versioned release packaging, install, upgrade and
# one-step rollback with a stable wrapper.
#
#   1. scripts/package-release.sh builds a versioned archive (binary +
#      operators/<pkg>/<artifact> + VERSION) with a .sha256 file.
#   2. install-release.sh installs it; the wrapper reports the release version
#      and resolves catalog operators from the installed operators dir even
#      when invoked from an unrelated working directory.
#   3. a second archive labelled 0.1.11 is installed with `upgrade`: current
#      switches atomically, the old release stays on disk, version flips.
#   4. `rollback` returns to the previous VERSION (current symlink and version).
#   5. an archive that does not match its .sha256 is refused.
#
# Boundary: the second archive is the same binary with a different VERSION
# label — this gate proves the release mechanics, not cross-version wire
# compatibility (which stays an explicit open item).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p98.XXXXXX)"
PASS=0
fail() { echo "E2E-P98-RELEASE-INSTALL FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P98-RELEASE-INSTALL PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

ARCHIVE="$(scripts/package-release.sh --binary "$EXE" --out "$WORK/dist" 2> "$WORK/package.err")" ||
  { cat "$WORK/package.err" >&2; fail "1: package-release failed"; }
[ -f "$ARCHIVE" ] || { cat "$WORK/package.err" >&2; fail "1: package-release did not print an archive path"; }
[ -f "$ARCHIVE.sha256" ] || fail "1: no .sha256 alongside the archive"
tar -tzf "$ARCHIVE" | grep -q '^bin/moonflux-bin$' || fail "1: archive lacks bin/moonflux-bin"
tar -tzf "$ARCHIVE" | grep -q '^operators/operator-aggregate/operator-aggregate.wasm$' ||
  fail "1: archive lacks the operator layout MOONFLUX_OPERATORS_DIR reads"
tar -tzf "$ARCHIVE" | grep -q '^VERSION$' || fail "1: archive lacks VERSION"
VERSION="$(tr -d '[:space:]' < VERSION)"
pass "1. package-release produced $ARCHIVE with binary, operators and VERSION"

PREFIX="$WORK/prefix"
scripts/install-release.sh install --prefix "$PREFIX" --archive "$ARCHIVE" --sha256 "$ARCHIVE.sha256" \
  > "$WORK/install.out" 2>&1 || { cat "$WORK/install.out" >&2; fail "2: install failed"; }
GOT="$("$PREFIX/bin/moonflux" version 2>&1)" || { echo "$GOT" >&2; fail "2: installed wrapper failed"; }
[ "$GOT" = "moonflux $VERSION" ] || fail "2: wrapper reports '$GOT', expected 'moonflux $VERSION'"
# run from an unrelated cwd: the wrapper must supply the installed operator dir
(cd /tmp && "$PREFIX/bin/moonflux" operator list > "$WORK/oplist.txt" 2>&1) ||
  { cat "$WORK/oplist.txt" >&2; fail "2: installed operator list failed from /tmp"; }
grep -q "operator-aggregate	builtin	std.aggregate@1.0.0	stateful	builtin" "$WORK/oplist.txt" ||
  { cat "$WORK/oplist.txt" >&2; fail "2: installed wrapper did not resolve operator artifacts"; }
pass "2. install: wrapper reports $VERSION and resolves catalog operators from /tmp"

# ---- 3. build a second labelled archive and upgrade ----
mkdir -p "$WORK/v2"
tar -xzf "$ARCHIVE" -C "$WORK/v2"
printf '0.1.11\n' > "$WORK/v2/VERSION"
tar -czf "$WORK/moonflux-0.1.11.tar.gz" -C "$WORK/v2" bin operators VERSION
(cd "$WORK" && shasum -a 256 moonflux-0.1.11.tar.gz > moonflux-0.1.11.tar.gz.sha256)
scripts/install-release.sh upgrade --prefix "$PREFIX" --archive "$WORK/moonflux-0.1.11.tar.gz" \
  --sha256 "$WORK/moonflux-0.1.11.tar.gz.sha256" > "$WORK/upgrade.out" 2>&1 ||
  { cat "$WORK/upgrade.out" >&2; fail "3: upgrade failed"; }
GOT="$("$PREFIX/bin/moonflux" version 2>&1)"
[ "$GOT" = "moonflux 0.1.11" ] || fail "3: upgraded wrapper reports '$GOT'"
[ "$(basename "$(readlink "$PREFIX/current")")" = "0.1.11" ] || fail "3: current did not switch to 0.1.11"
[ -d "$PREFIX/releases/$VERSION" ] || fail "3: old release was deleted by upgrade"
(cd /tmp && "$PREFIX/bin/moonflux" operator list > "$WORK/oplist2.txt" 2>&1) ||
  { cat "$WORK/oplist2.txt" >&2; fail "3: operator list failed after upgrade"; }
grep -q "std.aggregate@1.0.0" "$WORK/oplist2.txt" || fail "3: operator resolution broke after upgrade"
pass "3. upgrade switched current to 0.1.11 and kept the previous release on disk"

# ---- 4. rollback ----
scripts/install-release.sh rollback --prefix "$PREFIX" > "$WORK/rollback.out" 2>&1 ||
  { cat "$WORK/rollback.out" >&2; fail "4: rollback failed"; }
GOT="$("$PREFIX/bin/moonflux" version 2>&1)"
[ "$GOT" = "moonflux $VERSION" ] || fail "4: rolled-back wrapper reports '$GOT'"
[ "$(basename "$(readlink "$PREFIX/current")")" = "$VERSION" ] || fail "4: current did not return to $VERSION"
scripts/install-release.sh status --prefix "$PREFIX" > "$WORK/status.out" 2>&1 || fail "4: status failed"
grep -q "^current: $VERSION$" "$WORK/status.out" || { cat "$WORK/status.out" >&2; fail "4: status lacks current"; }
grep -q "^previous: 0.1.11$" "$WORK/status.out" || { cat "$WORK/status.out" >&2; fail "4: status lacks previous"; }
pass "4. rollback returned to $VERSION and status reports both releases"

# ---- 5. checksum mismatch is refused ----
cp "$ARCHIVE" "$WORK/tampered.tar.gz"
printf 'x' >> "$WORK/tampered.tar.gz"
if scripts/install-release.sh install --prefix "$WORK/badprefix" --archive "$WORK/tampered.tar.gz" \
  --sha256 "$ARCHIVE.sha256" > "$WORK/tamper.out" 2>&1; then
  fail "5: a tampered archive was installed"
fi
grep -q "checksum mismatch" "$WORK/tamper.out" || { cat "$WORK/tamper.out" >&2; fail "5: refusal lacks the checksum reason"; }
pass "5. an archive that does not match its sha256 is refused by name"

echo "E2E-P98-RELEASE-INSTALL: $PASS passed"
