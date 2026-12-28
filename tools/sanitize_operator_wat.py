#!/usr/bin/env python3
"""Strip the WASI print import that newer MoonBit wasm builds link in.

The operator sandbox contract is "guest has no imports" (AGENTS §8.1). MoonBit
0.1.20261029 links `wasi_snapshot_preview1.fd_write` for its panic/print helper
in `--target wasm` executables. The only caller is the guest's own panic
printing; replacing the import with a local no-op keeps the guest import-free
(and drops panic text instead of letting it reach the host). Any *other*
import is refused: this is a narrow toolchain workaround, not a sandbox hole.

Usage: python3 tools/sanitize_operator_wat.py <operator.wat>
The rewritten module is written over the sibling `.wasm` file.
"""
from __future__ import annotations

import re
import shutil
import subprocess
import sys
from pathlib import Path

IMPORT = re.compile(
    r'^\s*\(import "wasi_snapshot_preview1" "fd_write".*?\)\)\)\n',
    re.M | re.S,
)
STUB = (
    "(func $fd_write (param i32) (param i32) (param i32) (param i32) (result i32)\n"
    " (i32.const 0))\n"
)


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    wat_path = Path(sys.argv[1])
    wasm_path = wat_path.with_suffix(".wasm")
    text = wat_path.read_text(encoding="utf-8")
    if not IMPORT.search(text):
        if re.search(r"^\s*\(import ", text, re.M):
            raise SystemExit(f"{wat_path}: unexpected import remains; refusing to strip")
        return  # already import-free (older toolchain); leave the built wasm alone
    stripped = IMPORT.sub(STUB, text, count=1)
    if re.search(r"^\s*\(import ", stripped, re.M):
        raise SystemExit(f"{wat_path}: other imports remain; refusing to strip")
    wat_path.write_text(stripped, encoding="utf-8")
    opt = shutil.which("moon-wasm-opt")
    if opt is None:
        candidate = Path.home() / ".moon" / "bin" / "moon-wasm-opt"
        if candidate.exists():
            opt = str(candidate)
        else:
            raise SystemExit("sanitize_operator_wat: moon-wasm-opt not found")
    subprocess.run(
        [opt, str(wat_path), "--all-features", "-o", str(wasm_path)], check=True
    )
    print(f"sanitized {wasm_path} (WASI fd_write import replaced with a local no-op)")


if __name__ == "__main__":
    main()
