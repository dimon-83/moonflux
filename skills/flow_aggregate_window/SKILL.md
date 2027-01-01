---
name: flow_aggregate_window
description: Render a FlowSpec with a tumbling or sliding aggregate rule
---

# Windowed Aggregate Flow

This read-only Skill renders a complete FlowSpec v1 document with an
`aggregate` rule: a file source flows through a keyed tumbling or sliding
window, computes the requested aggregates, and writes one record per closed
window to an append-only result topic. The Skill only renders and plans; it
never applies or writes state.

## When to use

- Use when the user wants per-point windowed statistics such as "count and
  average of `value` per point in one-minute tumbling windows".
- Use for `tumbling` windows (`ms`) and event-triggered `sliding` windows
  (`ms`), with `count`, `sum`, `avg`, `min`, `max`, `collect`, or `stddev`.
- Do not use for consecutive-threshold alarms (use
  `flow_consecutive_alert`), hopping/session/count windows, joins, HAVING
  filters, webhooks, Result Bus, or non-file sources.

## Workflow

1. Choose the parameters and call the read-only Skill tool
   `moonflux_skill_flow_aggregate_window`. It renders this template and runs
   the real FlowSpec compiler. With the CLI, render the template into a
   temporary file and run `moonflux flow plan --file <spec>`.
2. Review the rendered spec and the plan: `std.keyfield@1.0.0` followed by
   `std.aggregate@1.0.0`, the window shape (`window_ms`), the event-time field
   (`time_field`), result key `group`, and the state/result topics.
3. Apply only after explicit user confirmation through the separate write path
   (`moonflux flow apply --file <spec> --data-dir <dir>`, or MCP
   `moonflux_flow_apply` with the matching `plan_id` and `confirm:true` when
   `--allow-write` is enabled). The Skill itself is read-only.
4. Run with `moonflux flow run --name <flow_id> --data-dir <dir>` and inspect
   the result topic. Windows close on data arrival; a trailing window does not
   emit until a later event advances the window.

## Parameters

All parameters are required; the template has no default mechanism.

| Parameter | Type | Meaning |
| :--- | :--- | :--- |
| `flow_id` | string | DNS-1123 label; flow id, state topic name, source of `<flow_id>-in`. |
| `source_path` | string | Path of the newline-delimited JSON input file. |
| `field` | string enum `ts` / `event_time` | Event-time column used by the window. |
| `window_type` | string enum `tumbling` / `sliding` | Window shape; both accept only `type` and `ms`. |
| `window_ms` | integer >= 1 | Window size in milliseconds. |
| `aggregates` | array of objects | One or more `{op, field?, as}` definitions. |

Each aggregate entry has:

- `op`: `count`, `sum`, `avg`, `min`, `max`, `collect`, or `stddev`.
- `field`: `value`, `cod`, or `temperature` for every op except `count`
  (omit it for `count`).
- `as`: one of the aliases declared in `WindowStats`; use the conventional
  pairing `count->cnt`, `sum->total`, `avg->avgValue`, `min->minValue`,
  `max->maxValue`, `stddev->stddevValue`, `collect->values`.

## Boundaries and assumptions

- The generated `Sample` schema is fixed: `point` (string key), `value`/`cod`/
  `temperature` (float), and `ts`/`event_time` (datetime). Arbitrary field
  names and types are not parameterized.
- `timeFormat` is fixed to `iso8601`; for epoch milliseconds or other timestamp
  columns, edit the rendered spec directly.
- `window_type` is restricted to `tumbling` and `sliding` because both are
  expressed by `{type, ms}`. `hopping` needs `hopMs`, `session` needs
  `gapMs`/`maxMs`, and `count` needs `size`/`interval`; those shapes cannot be
  derived from `window_ms` alone and are not exposed by this template.
- The `WindowStats` result schema always declares `window_start`,
  `window_end`, `group`, `cnt`, `total`, `avgValue`, `minValue`, `maxValue`,
  `stddevValue`, and `values`. Unused alias columns are simply absent from
  emitted records. `collect` should use alias `values` (array) and the
  conventional alias pairing above is not enforced by JSON Schema or the
  FlowSpec parser.
- `late` is always `reject` and `having` is omitted; `collect` requires the
  `array` result column, which is declared. Only one result and no
  subscriptions are emitted.
- The result topic is fixed to `moonflux-aggregate-results` (append-only); the
  state topic is `flow_id`. Choose a `flow_id` other than
  `moonflux-aggregate-results` so state and result topics do not collide.
- Window closing is data-driven (no wall-clock/idle timer in FlowSpec). A
  finite input whose last window has no following event leaves that window
  unclosed. The generated spec uses only builtins and never a wasm path.

## References

- FlowSpec aggregate rules, windows, aliases, and HAVING: `docs/flow-spec.md`
  §2.3; MCP resource `moonflux://docs/flow-spec`.
- Compiler tests/examples: `core/flow_test/flow_test.mbt` (`aggregate_fixture`).
- AI/MCP Skill model and safety boundaries: `docs/ai-mcp-skill-plan.md` §5.
- Operator catalog: `moonflux_operator_list` / `moonflux_operator_describe`
  or the `moonflux://operators` resource.
