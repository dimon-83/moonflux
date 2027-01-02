#!/bin/bash
# E2E-P210-STATE-ENCODING-CONTRACT: manifest `state.encodingVersion` must name
# the current state encoding, and the generated catalog must carry it.
# `tools/gen_operator_catalog.py` rejects a keyed operator that is absent from
# STATE_ENCODING_VERSION or disagrees with it; this gate runs that check and
# verifies the hot stateful operators in the embedded catalog (the old
# aggregate/threshold-run manifests both lied with encodingVersion 1).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PASS=0
TMP_OUT="$(mktemp /tmp/moonflux-p210.XXXXXX)"
cleanup() { rm -f "$TMP_OUT"; }
trap cleanup EXIT
fail() { echo "E2E-P210-STATE-ENCODING-CONTRACT FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P210-STATE-ENCODING-CONTRACT PASS: $*"; PASS=$((PASS + 1)); }

python3 tools/gen_operator_catalog.py --check > "$TMP_OUT" 2>&1 || {
  cat "$TMP_OUT" >&2
  fail "generated operator catalog is stale or violates the state-encoding contract"
}
pass "1. gen_operator_catalog --check accepts the current manifests and generated catalog"

python3 - <<'PY' || exit 1
import json
import pathlib
import re

root = pathlib.Path("apps")
expected = {
    "std.aggregate": 6,
    "std.analytic": 2,
    "std.counter": 2,
    "std.dedupe": 2,
    "std.sequence": 3,
    "std.threshold-run": 2,
    "std.timeseries": 1,
    "std.timeout": 1,
}
for op, want in expected.items():
    manifest = json.loads((root / f"operator-{op.removeprefix('std.')}" / "operator.json").read_text())
    got = manifest["state"]
    assert got["keyed"] is True, (op, got)
    assert got["encodingVersion"] == want, (op, got)
    # E2 capability contract: every key_ttl_ms-capable operator declares it.
    assert got.get("ttl") is True, (op, got)
    assert set(got) == {"keyed", "encodingVersion", "ttl"}, (op, got)

text = pathlib.Path("apps/moonflux/operator_catalog.mbt").read_text()
m = re.search(r"#\|(\{.*\})", text)
assert m, "embedded catalog payload not found"
catalog = json.loads(m.group(1))
by_id = {entry["id"]: entry for entry in catalog["operators"]}
for op, want in expected.items():
    got = by_id[op]["state"]
    assert got == {"keyed": True, "encodingVersion": want, "ttl": True}, (op, got)

# Stateless operators still declare encodingVersion 0 and no TTL capability;
# keyed operators outside the TTL table must not claim it.
for entry in catalog["operators"]:
    st = entry["state"]
    assert set(st) <= {"keyed", "encodingVersion", "ttl"}, (entry["id"], st)
    if not st["keyed"]:
        assert st["encodingVersion"] == 0, (entry["id"], st)
        assert st.get("ttl", False) is False, (entry["id"], st)
    if entry["id"] in expected:
        assert st.get("ttl") is True, (entry["id"], st)
    else:
        assert st.get("ttl", False) is False, (entry["id"], st)
print("state encoding contract verified for", len(expected), "operators")
PY
pass "2. aggregate=6, threshold-run=2, sequence=3, analytic=2, counter/dedupe=2, timeseries/timeout=1 are in manifest and embedded catalog; each declares state.ttl=true and no other operator claims it"

echo "E2E-P210-STATE-ENCODING-CONTRACT: $PASS/2 passed"
