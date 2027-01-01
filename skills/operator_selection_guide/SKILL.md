---
name: operator_selection_guide
description: Choose moonflux operators from the catalog and read their contracts
---

# Operator Selection Guide

A read-only decision guide for choosing among moonflux operators. It has no
template, no parameters, and no write path: it tells an agent which read-only
catalog calls to make and how to pick the right operator for a task.

## When to use

- Use when the user asks which operator to use, asks whether an operator is
  available in this binary, or needs to know what config a builtin operator
  accepts before writing or rendering a PipelineSpec/FlowSpec.
- Use before hand-guessing an operator id, version, runtime, or config shape.
- Do not use to apply, run, install, or upload operators; do not use it as a
  substitute for the real `pipeline plan`/`flow plan` compiler check.

## Workflow

1. **List first.** Call the read-only MCP tool `moonflux_operator_list` (or
   `moonflux operator list`), or read the `moonflux://operators` resource. The
   list reports each operator's id@version, status (`ok`, `builtin`,
   `unusable`), category, runtime (`builtin` or `wasm`), and summary. Sort and
   availability come from the embedded catalog, not from guesses.
2. **Describe the candidate.** Call `moonflux_operator_describe` with the
   catalog id (for example `std.predicate@1.0.0`; or the CLI
   `moonflux operator describe --operator <id>`). This shows module/runtime
   facts, budgets and the operator's summary. Only ids are accepted; there is
   no arbitrary file-path argument.
3. **Choose by job** (config contracts below are the operator-side truth; check
   describe/manifest before relying on an optional key):
   - `std.filter@1.0.0` — raw byte/value filter. Config: optional `min_len`
     (non-negative integer, byte length) and `contains` (string); all supplied
     rules must hold. It does not parse JSON fields.
   - `std.predicate@1.0.0` — JSON field predicate. Config: `field` (string),
     `op` (`lt`/`le`/`gt`/`ge`/`eq`/`ne`), `value` (number, string, or boolean),
     optional `missing` (`drop` default, or `keep`). Ordering ops apply to
     numbers; text and booleans support only `eq`/`ne`.
   - `std.keyfield@1.0.0` — set the record key from a JSON field. Config:
     `field` (string), optional `map` (string to non-empty string), `default`
     (non-empty string), `lowercase` (boolean). Keys are text; missing, null,
     or non-integral numeric values fail unless `default` is configured.
   - `std.aggregate@1.0.0` — keyed windowed aggregation (stateful). Config uses
     a window (`tumbling`/`hopping`/`session`/`count`/`sliding`) plus
     `aggregates` entries `{op, field?, as}`; ops include count, sum, avg, min,
     max, collect, stddev. It emits on window close and requires a state topic
     (`state.topic` or `execution.state.topic`) and event time for time windows.
   - Other stateless transforms include `std.identity`, `std.upper`, and
     `std.keyconst`; inspect their describe entries before use.
4. **Then write/plan, never apply directly from this guide.** Put the chosen
   operator into a PipelineSpec/FlowSpec (or use a template Skill such as
   `pipeline_builtin_rules` or `flow_aggregate_window`). Run the real plan
   first (`moonflux pipeline plan` / `moonflux flow plan`), review the diff and
   metadata, and only then proceed through the separate confirmed write path.

## When to prefer which

- Prefer `std.predicate` when filtering on a JSON field value; prefer
  `std.filter` only for raw length/substring filtering of opaque payloads.
- Use `std.keyfield` when downstream stateful operators or partitioning need a
  record key derived from a field; do not invent a second key rule elsewhere.
- Use `std.aggregate` only when the task is per-key windowed aggregation; it is
  stateful, so plan the state topic and window semantics. For FlowSpec
  `consecutive`/`aggregate` rules, the compiler chooses
  `std.keyfield` + `std.threshold-run`/`std.aggregate` for you.
- Check runtime: native/builtin entries need no wasm artifact; wasm entries
  need the artifact and wasmtime. The list marks what this binary can use.

## Parameters

None. This is a guide only.

## Boundaries

- Fully read-only: list/describe do not compile, install, load, or modify
  operators, and this guide never writes topology, specs, or audit entries.
- `operator list` availability is a fact about the current binary/catalog; do
  not assume an operator exists just because it is documented in the repo.
- Examples/statuses in the catalog can be `example`/`test`/`unusable`; prefer
  catalog-listed stable operators unless the user explicitly wants an example.
- The guide cannot replace the spec/operator validation at plan/apply time;
  always confirm the concrete spec with the real parser/plan.

## References

- Operator authoring and config contracts: `docs/operator-authoring-guide.md`.
- FlowSpec rule-to-operator compilation and builtins: `docs/flow-spec.md` §2
  and `moonflux://docs/flow-spec`.
- PipelineSpec and user guide: `docs/user-guide.md`; MCP resource
  `moonflux://docs/user-guide`.
- Catalog resource: `moonflux://operators`; tools `moonflux_operator_list`,
  `moonflux_operator_describe`.
- AI/MCP Skill model: `docs/ai-mcp-skill-plan.md` §5.
