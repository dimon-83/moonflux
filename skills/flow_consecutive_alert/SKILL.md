---
name: flow_consecutive_alert
description: Render a FlowSpec for a consecutive-bucket threshold alert
---

# Consecutive Threshold Alert Flow

This read-only Skill renders a complete FlowSpec v1 document with a `consecutive`
rule: a boolean-style alert after a numeric field exceeds a threshold for N
consecutive time buckets. It is modeled on `examples/flows/cod-alert/flow.json`.
The Skill never applies or writes anything; it returns a spec plus the normal
plan for review.

## When to use

- Use when the user wants an alert such as "cod above 300 for 8 hours" or
  "temperature above 80.5 for 3 five-minute buckets" from a local JSONL file.
- Use when the input can fit the fixed `Sample` schema below and the user
  wants FIRING/RESOLVED events written to the fixed result topic.
- Do not use for windowed `count`/`sum`/`avg` aggregation, joins, HTTP/MQTT/Kafka
  sources, webhooks, or Result Bus projection. Use `flow_aggregate_window` for
  aggregates or write/edit a FlowSpec directly for other shapes.

## Workflow

1. Pick the parameters and call the Skill tool `moonflux_skill_flow_consecutive_alert`
   (read-only). It renders this template and runs the real FlowSpec compiler.
   If you are driving the CLI directly, render the template into a temporary
   file and run `moonflux flow plan --file <spec>`.
2. Review the returned spec and plan: task id, the compiled
   `std.keyfield@1.0.0` + `std.threshold-run@1.0.0` chain, data topic
   `<flow_id>-in`, result topic, and state topic. Fix parameters and re-render
   if anything is wrong.
3. Apply only after explicit user confirmation, through the separate write
   path (`moonflux flow apply --file <spec> --data-dir <dir>` or the MCP
   `moonflux_flow_apply` with matching `plan_id` and `confirm:true` when
   `--allow-write` is enabled). The Skill itself is read-only.
4. Run the flow with `moonflux flow run --name <flow_id> --data-dir <dir>` and
   observe the result topic; `plan` never writes.

## Parameters

All parameters are required in this version. Whole-value template placeholders
have no default or omission mechanism, so the quality gate and late policy are
always rendered.

| Parameter | Type | Meaning |
| :--- | :--- | :--- |
| `flow_id` | string | DNS-1123 label; flow id, state topic name, and source of `<flow_id>-in`. |
| `source_path` | string | Path of the newline-delimited JSON input file. |
| `field` | string enum `value` / `cod` / `temperature` | Numeric Sample field compared with `gt`. |
| `threshold` | number | Threshold for the `gt` condition. |
| `bucket` | string or integer | `1h`, `60m`, `3600s`, or positive milliseconds. |
| `count` | integer >= 1 | Consecutive matching buckets required for FIRING. |
| `quality_field` | string enum `quality` | Quality column; fixed to the declared `quality` field. |
| `late` | string enum `reject` / `drop` | Late record policy. |

Example: `flow_id=cod-alert`, `field=cod`, `threshold=300`, `bucket=1h`,
`count=8`, `quality_field=quality`, `late=reject` renders the COD alert shape.

## Boundaries and assumptions

- The generated `Sample` schema is fixed: `point` (string key), `value`/`cod`/
  `temperature` (float), `ts` (datetime), and optional enum `quality`
  (`good`/`bad`/`missing`). It cannot express arbitrary field names or types.
- `source_path` must point to JSONL records with those fields. Event time is
  always `ts` with `timeFormat: iso8601`; for `epoch_ms` or another timestamp
  field, edit the rendered spec directly.
- The quality gate is always emitted with `optional: true` and `good` =
  `["good"]`. A missing optional `quality` column does not by itself reject a
  record, but the `quality` field itself is always declared in the schema.
- `bucket` accepts only the three named strings or positive integer
  milliseconds; other strings fail the real FlowSpec compiler.
- The result topic is fixed to `moonflux-alert-results` (append-only). The
  state topic is `flow_id`; choose a `flow_id` other than
  `moonflux-alert-results` so the state and result topics do not collide.
- Only one result and no webhook subscription is emitted. Multi-rule/multi-result
  shapes, subscriptions, `result_bus`, join pre-transforms, and `dead_letter`
  are outside this template.
- The rule is data-driven and deterministic: no wall-clock timer, idle
  watermark, or out-of-band trigger. Late records follow `late`; missing buckets
  break a consecutive run (`gap: break`).
- The generated spec uses only builtins (`std.keyfield@1.0.0` and
  `std.threshold-run@1.0.0`); it never references a wasm path.

## References

- FlowSpec fields and rule semantics: `docs/flow-spec.md` (especially §1, §2,
  §2.1, and §2.3); MCP resource `moonflux://docs/flow-spec`.
- Reference example: `examples/flows/cod-alert/flow.json`.
- AI/MCP Skill model and safety boundaries: `docs/ai-mcp-skill-plan.md` §5.
- Operator details: `moonflux_operator_list` / `moonflux_operator_describe` or
  the `moonflux://operators` resource.
