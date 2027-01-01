---
name: pipeline_builtin_rules
description: Render a builtin predicate, keyfield and upper PipelineSpec
---

# Builtin Rules Pipeline

This read-only Skill renders a single-machine PipelineSpec v1alpha1:

`file source -> std.predicate@1.0.0 -> std.keyfield@1.0.0 -> std.upper@1.0.0 -> stdout`

It gives an agent a small, verifiable pipeline for filtering a JSONL file by
one field and printing the matching records as uppercased text. The Skill
renders and plans only; it never applies, runs, or writes.

## When to use

- Use when the user wants a filtered, keyed, uppercased stdout preview from a
  local file using only compiled-in (builtin) operators, with no wasm artifact.
- Use with a JSONL input where each record is a JSON object and the filter
  field is present on every record that should survive the predicate.
- Do not use for stateful aggregation/windows, multiple sources, HTTP/MQTT/Kafka
  connectors, topic sinks, file sinks, or arbitrary operator chains. Build a
  PipelineSpec directly or use `flow_aggregate_window` for windowed aggregates.

## Workflow

1. Call the read-only Skill tool `moonflux_skill_pipeline_builtin_rules`. It
   renders this template and validates it with the real `@spec.parse_spec`
   parser. With the CLI, render the template into a temporary file and run
   `moonflux pipeline plan --file <spec> --data-dir <dir>`.
2. Review the rendered spec and plan: metadata name, data topic, the three
   builtin transforms with their configs, and the `stdout` sink. The plan
   prints the process list and diff without writing topology state.
3. Apply only after explicit user confirmation through the separate write path
   (`moonflux pipeline apply --file <spec> --data-dir <dir>`, or the MCP
   `moonflux_pipeline_apply` with matching `plan_id` and `confirm:true` when
   `--allow-write` is enabled). The Skill itself is read-only.
4. Run with `moonflux pipeline run --spec <spec> --data-dir <dir>` (or
   `pipeline plan` before apply) and inspect stdout. The file source is
   one-shot per run.

## Parameters

All parameters are required in this version.

| Parameter | Type | Meaning |
| :--- | :--- | :--- |
| `name` | string | DNS-1123 label; used for `metadata.name` and `spec.topic.name`. |
| `path` | string | Newline-delimited input file path for the file source. |
| `filter_field` | string | JSON field tested by `std.predicate` and used as key by `std.keyfield`. |
| `filter_op` | string enum `eq`/`ne`/`lt`/`le`/`gt`/`ge` | Comparison operator for the predicate. |
| `filter_value` | number, string, or boolean | Value compared against `filter_field`. |

Example: `filter_field=cod`, `filter_op=gt`, `filter_value=300` keeps records
whose numeric `cod` is greater than 300, keys each survivor by `cod`, and
uppercases its text.

## Boundaries and assumptions

- The three operator ids and versions are fixed to builtins compiled into the
  `moonflux` binary: `std.predicate@1.0.0`, `std.keyfield@1.0.0`, and
  `std.upper@1.0.0`. No wasm module path is emitted and `MOONFLUX_OPERATORS_DIR`
  is not needed.
- `std.predicate` config is exactly `{"field", "op", "value"}` (its optional
  `missing` key is not exposed and defaults to `drop`). `std.keyfield` config is
  exactly `{"field": filter_field}`. `std.upper` config is `{}`. Unknown config
  keys are refused by the operators at apply/run time.
- `std.predicate` semantics are type-sensitive: ordering operators (`lt`, `le`,
  `gt`, `ge`) work only on a numeric `value`; text and boolean values support
  only `eq`/`ne`. A field whose JSON type does not match `filter_value` yields
  false for that record; an unsupported operator/value combination fails closed
  with a structured error before output. Missing or non-JSON fields are dropped
  by default.
- `std.keyfield` runs after the predicate, so it only sees matching records;
  it maps the `filter_field` value to the record key. Missing, null, or
  non-integral numeric values would fail key extraction, so ensure matching
  records carry `filter_field`.
- `std.upper` uppercases record text (the value). It is not a projection or
  field-renaming operator; records remain one line each.
- `metadata.name` and `topic.name` are both `name`, and the source feeds that
  topic. The sink is `stdout` only; no result topic, state topic, webhook, or
  subscription is emitted.
- `pipeline plan` is read-only and shows the diff against the data directory's
  current topology; `pipeline apply` writes. The Skill never writes or applies.

## References

- PipelineSpec v1alpha1 structure, source/transform/sink rules, and unknown-key
  refusal: `core/spec/spec.mbt` and `docs/user-guide.md` (Pipeline section).
- Operator config contracts: `apps/operator-logic/logic.mbt` for
  `std.predicate` and `std.keyfield`; `apps/operator-logic/logic.mbt` and
  `apps/operator-upper/operator.mbt` for `std.upper`.
- Operator inventory: `moonflux_operator_list` / `moonflux_operator_describe`
  or the `moonflux://operators` resource.
- AI/MCP Skill model and safety boundaries: `docs/ai-mcp-skill-plan.md` §5.
