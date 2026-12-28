#!/usr/bin/env python3
"""Probe the exported ABI surface of built operator modules.

Reads the WAT emitted by `moon build --target wasm --output-wat` and
verifies, for every built operator module:

  * NO import section — a guest cannot reach the world (no WASI, no
    clock, no random source). This is the structural fact the host's
    purity assumption rests on, and it is checked HERE because a
    documented structural claim that no gate checks is folklore (P26
    closed that gap: the claim predates the check).
  * every ABI v1 export exists with its exact i32 signature (the
    buffered-call protocol).
  * ABI v2 (P26) is OPTIONAL but SYMMETRIC: a module exporting one of
    `mf_op_scalar_abi_version` / `mf_op_eval` must export BOTH, with
    the right signatures. A v1-only module (neither) stays valid.

It also checks the PUBLISHED C HEADER (apps/operator-sdk/include/
moonflux_operator.h) against these same expectations and against the
kernel's ABI version constant, so the author-facing contract cannot drift
from the implementation it describes (P30/T112).

Ground truth over binary guesswork: the WAT is the compiler's own
lowering.
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent

EXPECTED = {
    "mf_op_abi_version": "() -> (i32)",
    "mf_op_alloc_input": "(i32) -> (i32)",
    "mf_op_init": "(i32) -> (i32)",
    "mf_op_process": "(i32) -> (i32)",
    "mf_op_output_len": "() -> (i32)",
    "mf_op_last_status": "() -> (i32)",
    "mf_op_last_error": "() -> (i32)",
}

# ABI v2 (P26): optional as a pair — a scalar-capable module must
# export both, a v1-only module neither.
SCALAR_EXPECTED = {
    "mf_op_scalar_abi_version": "() -> (i32)",
    "mf_op_eval": "(i32, i32) -> (i32)",
}

# ABI v3 (T114): keyed state is optional as a pair, on the same terms as
# v2 — a stateful module exports both, a stateless one neither.
STATE_EXPECTED = {
    "mf_op_state_abi_version": "() -> (i32)",
    "mf_op_state_apply": "(i32) -> (i32)",
}


def probe(wat_path: pathlib.Path) -> list:
    problems = []
    text = wat_path.read_text()
    # 1. the structural fact: no import section. A guest with imports
    #    could reach the world, and every purity claim would have to be
    #    re-earned by inspection.
    for line in text.split("\n"):
        if re.match(r"\s*\(import ", line):
            problems.append(
                f"{wat_path.name}: has an import section ({line.strip()}) — "
                "guests must have no imports"
            )
            break
    # Line-based parse (moonc WAT): definitions start at column 0 as
    # "(func $name (param ...) (result ...)"; export lines are
    # '(export "name" (func $name))' and would otherwise poison a
    # whole-text regex with bare references.
    export_fn = {}
    sigs = {}
    lines = wat_path.read_text().split("\n")
    i = 0
    while i < len(lines):
        line = lines[i]
        m = re.match(r'\s*\(export "([^"]+)" \(func \$([\w.]*)\)\)', line)
        if m:
            export_fn[m.group(1)] = m.group(2)
            i += 1
            continue
        m = re.match(r"\s*\(func \$([\w.]*)", line)
        if not m or "(func $" in line.replace(line.split(")")[0] + ")", "", 1) and False:
            i += 1
            continue
        # function definition: the header may span lines (old WAT layout) or
        # sit on one line with an inline `(;N;) (type T)` annotation (new WAT
        # layout). Accumulate only the contiguous param/result header lines;
        # never swallow the body (a body's `(local ...)`/instructions are not
        # part of the signature).
        name = m.group(1)
        buffer = line
        i += 1
        while i < len(lines) and re.match(r"\s*\((param|result)\b", lines[i]):
            buffer += "\n" + lines[i]
            i += 1
        # strip a trailing bare-reference usage: definitions always
        # contain param/result or prologue_end; skip references
        if "(param " not in buffer and "(result " not in buffer:
            continue
        def vec(kind):
            # every group of that kind, not just the first: named
            # params come one per parenthesized group
            groups = re.findall(r"\(" + kind + r"[^)]*\)", buffer)
            out = []
            for group in groups:
                out += re.findall(r"i32|i64|f32|f64", group)
            return out
        sigs[name] = "({}) -> ({})".format(
            ", ".join(vec("param")), ", ".join(vec("result"))
        )
        continue
    def check(table, optional_pair=False):
        present = sum(1 for name in table if name in export_fn)
        if optional_pair and present == 0:
            return  # v1-only module: valid, and the pair stays absent
        if optional_pair and present != len(table):
            problems.append(
                f"{wat_path.name}: optional ABI exports are a PAIR — "
                f"{sorted(n for n in table if n in export_fn)} present, "
                f"{sorted(n for n in table if n not in export_fn)} missing"
            )
        for name, expected_sig in table.items():
            fn = export_fn.get(name)
            if fn is None:
                if not optional_pair:
                    problems.append(f"{wat_path.name}: missing export {name}")
                continue
            sig = sigs.get(fn, "signature-not-found")
            if sig != expected_sig:
                problems.append(
                    f"{wat_path.name}: {name} has {sig}, expected {expected_sig}"
                )

    check(EXPECTED)
    check(SCALAR_EXPECTED, optional_pair=True)
    check(STATE_EXPECTED, optional_pair=True)
    return problems


HEADER = ROOT / "apps" / "operator-sdk" / "include" / "moonflux_operator.h"
KERNEL_OPERATOR = ROOT / "core" / "operator" / "operator.mbt"


def check_header() -> list[str]:
    """The published C header must agree with the probe and the kernel.

    Two directions, both cheap and both falsifiable: every function the
    probe expects must be declared in the header (a guest author reading
    it must see the whole surface), and nothing else may be declared as
    an ABI entry point (a stale name must not survive as folklore). The
    header's ABI version must equal the kernel's.
    """
    problems: list[str] = []
    if not HEADER.exists():
        return [f"{HEADER.relative_to(ROOT)} is missing (the author-facing ABI contract)"]
    text = HEADER.read_text()
    declared = set(re.findall(r"\b(mf_op_[a-z_]+)\s*\(", text))
    expected = set(EXPECTED) | set(SCALAR_EXPECTED) | set(STATE_EXPECTED)
    for name in sorted(expected - declared):
        problems.append(f"header does not declare {name}")
    for name in sorted(declared - expected):
        problems.append(f"header declares {name}, which the ABI does not define")
    kernel = KERNEL_OPERATOR.read_text() if KERNEL_OPERATOR.exists() else ""
    match = re.search(r"pub const ABI_VERSION\s*(?::\s*Int\s*)?=\s*(\d+)", kernel)
    if not match:
        problems.append("core/operator: ABI_VERSION not found")
    else:
        version = match.group(1)
        if f"#define MOONFLUX_OPERATOR_ABI_VERSION {version}" not in text:
            problems.append(
                f"header does not pin the kernel ABI version {version}"
            )
    return problems


def main() -> int:
    problems = []
    for wat in ROOT.glob("_build/wasm/release/build/apps/operator-*/*.wat"):
        problems += probe(wat)
    for wat in ROOT.glob("_build/wasm/debug/build/apps/operator-*/*.wat"):
        problems += probe(wat)
    problems += check_header()
    if problems:
        for p in problems:
            print(p, file=sys.stderr)
        return 1
    print("operator ABI surface OK (modules + published header)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
