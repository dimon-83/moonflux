// moonflux — MoonBit full-stack streaming platform.
// Architecture: core (pure kernel, all backends) ← adapters (thin,
// single-target) ← apps (per-target packaging). See AGENTS.md.

name = "dimon-83/moonflux"

version = "0.1.10"

readme = "README.md"

repository = "https://github.com/dimon-83/moonflux"

license = "Apache-2.0"

keywords = [ "streaming", "fluvio", "kafka", "mqtt", "dataflow", "cli" ]

description = "moonflux — a MoonBit full-stack streaming platform (Fluvio-class capability, independently built)."

import {
  "dimon-83/mbel@0.6.1",
}
