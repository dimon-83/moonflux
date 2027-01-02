#!/usr/bin/env python3
"""Generate the embedded operator catalog from apps/operator-*/operator.json.

The per-operator manifest is the source of truth. The CLI binary carries a
generated copy so `operator list/describe` and FlowSpec compilation do not
depend on reading files next to the source tree.

Usage:
  python3 tools/gen_operator_catalog.py          # rewrite the generated file
  python3 tools/gen_operator_catalog.py --check  # exit 1 if it is stale
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "apps" / "moonflux" / "operator_catalog.mbt"
REQUIRED = ["id", "version", "abi", "category", "summary", "package", "artifact", "status"]
VALID_ABI = {1, 2, 3}
VALID_STATUS = {"stable", "experimental", "example", "test"}
# Optional runtime declaration: "native" and "both" are executed from the
# host's compiled-in registry when the operator is present there; "wasm"
# and an absent field mean the wasm artifact is the only runtime.
VALID_RUNTIME = {"wasm", "native", "both"}
# Stateful operators whose state format is versioned: the manifest's
# `state.encodingVersion` must name the current state encoding (the state
# payload's "v" for single-format operators; dedupe/counter count the
# legacy -> JSON transition as generation 2). This is a contract, not a
# generated value: adding or bumping a stateful operator requires an explicit
# decision here, and `--check` fails if the manifest and this table disagree.
STATE_ENCODING_VERSION = {
    "std.aggregate": 6,
    "std.analytic": 2,
    "std.average": 1,
    "std.balance": 1,
    "std.counter": 2,
    "std.dedupe": 2,
    "std.loadtable": 1,
    "std.sequence": 3,
    "std.state-probe": 1,
    "std.stuck": 1,
    "std.threshold-run": 2,
    "std.timeout": 1,
    "std.timeseries": 1,
    "std.topn": 1,
    "std.topwords": 1,
}
# Keyed operators that implement the event-time key TTL contract
# (`key_ttl_ms` config, watermark-driven expiry with tombstone deletion).
# `state.ttl` in the manifest is the queryable capability fact: it must be
# `true` for exactly these ids and absent (or false) for every other keyed
# operator, and a stateless operator must never declare it. Like
# STATE_ENCODING_VERSION this is a contract, not a generated value: adding a
# TTL-capable operator requires an explicit decision here, and `--check`
# fails if manifest and table disagree.
TTL_CAPABLE = {
    "std.aggregate",
    "std.analytic",
    "std.counter",
    "std.dedupe",
    "std.sequence",
    "std.threshold-run",
    "std.timeout",
    "std.timeseries",
}


def fail(msg: str) -> None:
    raise SystemExit("gen_operator_catalog: " + msg)


def collect() -> str:
    entries = []
    ids = set()
    keyed_ids = set()
    for manifest in sorted((ROOT / "apps").glob("operator-*/operator.json")):
        try:
            data = json.loads(manifest.read_text(encoding="utf-8"))
        except Exception as e:  # noqa: BLE001
            fail(f"{manifest}: invalid JSON: {e}")
        for key in REQUIRED:
            if key not in data or not isinstance(data[key], (str, int)):
                fail(f"{manifest}: missing/!string field {key!r}")
        if data["abi"] not in VALID_ABI:
            fail(f"{manifest}: abi must be one of {sorted(VALID_ABI)}")
        if data["status"] not in VALID_STATUS:
            fail(f"{manifest}: status must be one of {sorted(VALID_STATUS)}")
        if "runtime" in data and data["runtime"] not in VALID_RUNTIME:
            fail(
                f"{manifest}: runtime must be one of {sorted(VALID_RUNTIME)}"
            )
        if data["id"] in ids:
            fail(f"{manifest}: duplicate operator id {data['id']!r}")
        ids.add(data["id"])
        state = data.get("state")
        if (
            not isinstance(state, dict)
            or not {"keyed", "encodingVersion"} <= set(state)
            or not set(state) <= {"keyed", "encodingVersion", "ttl"}
        ):
            fail(
                f"{manifest}: state must be {{'keyed': bool, 'encodingVersion': int}} plus optional 'ttl': bool"
            )
        if not isinstance(state["keyed"], bool):
            fail(f"{manifest}: state.keyed must be a boolean")
        if type(state["encodingVersion"]) is not int:
            fail(f"{manifest}: state.encodingVersion must be an integer")
        if "ttl" in state and not isinstance(state["ttl"], bool):
            fail(f"{manifest}: state.ttl must be a boolean")
        if state["keyed"] and state["encodingVersion"] <= 0:
            fail(f"{manifest}: keyed state needs a positive state.encodingVersion")
        if not state["keyed"] and state["encodingVersion"] != 0:
            fail(f"{manifest}: stateless operator must declare encodingVersion 0")
        if state["keyed"]:
            keyed_ids.add(data["id"])
        else:
            if "ttl" in state:
                fail(f"{manifest}: stateless operator must not declare state.ttl")
            if data["id"] in TTL_CAPABLE:
                fail(
                    f"{manifest}: TTL_CAPABLE lists {data['id']} but its manifest is stateless"
                )
        if state["keyed"]:
            declared_ttl = state.get("ttl", False)
            if data["id"] in TTL_CAPABLE and declared_ttl is not True:
                fail(
                    f"{manifest}: {data['id']} is in TTL_CAPABLE and must declare state.ttl: true"
                )
            if data["id"] not in TTL_CAPABLE and declared_ttl:
                fail(
                    f"{manifest}: state.ttl says {data['id']} is TTL-capable but TTL_CAPABLE does not list it"
                )
        expected = STATE_ENCODING_VERSION.get(data["id"])
        if state["keyed"]:
            if expected is None:
                fail(
                    f"{manifest}: add {data['id']} to STATE_ENCODING_VERSION with its current state version"
                )
            if state["encodingVersion"] != expected:
                fail(
                    f"{manifest}: state.encodingVersion={state['encodingVersion']} but STATE_ENCODING_VERSION says {expected}"
                )
        elif expected is not None:
            fail(
                f"{manifest}: STATE_ENCODING_VERSION lists {data['id']} but its manifest is stateless"
            )
        if not manifest.parent.name == data["package"].split("/")[-1]:
            fail(f"{manifest}: package does not match the containing directory")
        entries.append(data)
    if not entries:
        fail("no operator manifests found under apps/operator-*/operator.json")
    for op in sorted(TTL_CAPABLE - keyed_ids):
        fail(f"TTL_CAPABLE lists {op} but no keyed manifest declares it")
    payload = {"operators": entries}
    text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    lines = [
        "// GENERATED by tools/gen_operator_catalog.py; do not edit by hand.",
        "// Source of truth: apps/operator-*/operator.json",
        "",
        "///|",
        "let operator_catalog_json : String =",
        "  #|" + text,
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    rendered = collect()
    if "--check" in sys.argv[1:]:
        if not OUT.exists() or OUT.read_text(encoding="utf-8") != rendered:
            print(f"gen_operator_catalog: {OUT} is stale; run tools/gen_operator_catalog.py")
            raise SystemExit(1)
        print("operator catalog up to date")
        return
    OUT.write_text(rendered, encoding="utf-8")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
