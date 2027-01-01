// SPDX-License-Identifier: Apache-2.0
// Streaming columnar fast path for `pipeline run`.
//
// The offline batch engine established the columnar kernels for a single
// stateless pass over a file. This file lifts the same kernels into a
// stateful, multi-batch executor that the streaming host can call in place of
// the row chain for a documented subset:
//
//   * mbel-record nodes (the first one may unnest; later ones are scalar
//     filter/key/project over typed columns);
//   * std.analytic lag/acc_sum, std.timeseries alpha EWMA (epoch_ms),
//     std.aggregate count windows over scalar rolling aggregates.
//
// Everything else is refused by `plan_stream`, and the host falls back to the
// row engine. The row engine stays the semantic authority: state text is
// encoded/decoded by the pure operator-logic packages through their snapshot
// APIs, and state updates are emitted in exactly the row engine's order (one
// update per key per `MOONFLUX_OP_BATCH_RECORDS` call piece). The host stages
// and commits them through the same sink-first path as any other node.

///|
pub(all) struct StreamEnv {
  /// Reads existing state entries for one node's call piece. The host maps
  /// guest keys to the node's scoped namespace; this engine never invents a
  /// namespace or reads a state file directly.
  load_state : (Int32, Array[String]) -> Result[
    Array[@operator.StateEntry],
    String,
  ]
  /// The call-piece size the row engine uses (`MOONFLUX_OP_BATCH_RECORDS`).
  op_batch_records : Int32
}

///|
pub(all) struct StreamStateUpdate {
  node_index : Int32
  entries : Array[@operator.StateEntry]
}

///|
pub(all) struct StreamBatch {
  records : Array[@protocol.Record]
  state_updates : Array[StreamStateUpdate]
  node_ms : Array[Int64]
}

///|
priv enum StreamNode {
  Record(@spec.RecordSpec)
  Analytic(@an_logic.AnalyticConfig)
  Timeseries(@ts_logic.TsConfig)
  Aggregate(@agg_logic.AggConfig)
}

///|
pub struct StreamPlan {
  priv nodes : Array[StreamNode]
}

///|
fn stream_now_ms() -> Int64 {
  @env.now().reinterpret_as_int64()
}

///|
fn stream_is_finite(x : Double) -> Bool {
  x == x && x - x == 0.0
}

///|
fn stream_contains(xs : Array[String], want : String) -> Bool {
  for x in xs {
    if x == want {
      return true
    }
  }
  false
}

///|
/// Whether a count-window aggregate config takes the event-based rolling
/// emitter in the row engine. The streaming kernel mirrors that path; configs
/// without any span or rolling-only operator stay on the row engine until the
/// stats-rebuild path is also covered.
fn stream_agg_uses_rolling(cfg : @agg_logic.AggConfig) -> Bool {
  for agg in cfg.aggregates {
    if agg.span > 0L ||
      agg.op == "mad" ||
      agg.op == "mse" ||
      agg.op == "slope" ||
      agg.op == "argmax" ||
      agg.op == "argmin" ||
      agg.op == "lag" {
      return true
    }
  }
  false
}

///|
/// Whether every count-window aggregate is served from retained events alone
/// (collect / last_value / fieldless count), the row engine's stats-free
/// direct path.
fn stream_agg_stats_free(cfg : @agg_logic.AggConfig) -> Bool {
  for agg in cfg.aggregates {
    if agg.op == "collect" || agg.op == "last_value" {
      continue
    }
    if agg.op == "count" && agg.field_idx < 0 {
      continue
    }
    return false
  }
  true
}

///|
/// Builds a streaming plan, or names why this chain cannot run columnar. A
/// refusal is expected and the host falls back to the row engine; it is not a
/// pipeline error.
pub fn plan_stream(spec : @spec.PipelineSpec) -> Result[StreamPlan, String] {
  if spec.transforms.length() == 0 {
    return Err("columnar streaming needs at least one transform")
  }
  if spec.watermark_idle_ms is Some(_) ||
    spec.watermark_eof_flush ||
    spec.watermark_event_time is Some(_) {
    return Err(
      "columnar streaming does not implement the host watermark / EOF / event-time watermark control channel (watermark.idle_ms, watermark.eof_flush or watermark.event_time)",
    )
  }
  let nodes : Array[StreamNode] = []
  let mut stateful = 0
  for i, tr in spec.transforms {
    match tr {
      @spec.RecordTransform(rs) => {
        if rs.on_error != "fail" {
          return Err(
            "transforms[\{i}] (mbel-record): on_error='\{rs.on_error}'; columnar streaming supports only on_error='fail'",
          )
        }
        if rs.functions != "" {
          return Err(
            "transforms[\{i}] (mbel-record): function set '\{rs.functions}' is not supported by columnar streaming",
          )
        }
        if i == 0 {
          // The first record node is handled by the prelude fast path or the
          // row prelude fallback, so any prelude shape is acceptable here.
          ()
        } else {
          if rs.unnest is Some(_) {
            return Err(
              "transforms[\{i}] (mbel-record): unnest is only supported in the initial mbel-record prelude",
            )
          }
          match validate_record_exprs(i, rs, false) {
            Ok(_) => ()
            Err(e) => return Err(e)
          }
        }
        nodes.push(StreamNode::Record(rs))
      }
      @spec.BuiltinTransform(op, config) => {
        let base = match base_operator(op) {
          Ok(b) => b
          Err(e) => return Err("transforms[\{i}] (builtin): \{e}")
        }
        match validate_builtin(op, config) {
          Ok(_) => ()
          Err(e) => return Err("transforms[\{i}] (builtin): \{e}")
        }
        let bytes = @utf8.encode(config)
        match base {
          "std.analytic" => {
            let cfg = match @an_logic.analytic_parse_config(bytes) {
              Ok(c) => c
              Err(e) => return Err("transforms[\{i}] (builtin): \{e}")
            }
            if cfg.key_ttl_ms > 0L {
              return Err(
                "transforms[\{i}] (builtin): std.analytic key_ttl_ms needs watermark expiry; the row engine owns it",
              )
            }
            nodes.push(StreamNode::Analytic(cfg))
            stateful += 1
          }
          "std.timeseries" => {
            let cfg = match @ts_logic.timeseries_parse_config(bytes) {
              Ok(c) => c
              Err(e) => return Err("transforms[\{i}] (builtin): \{e}")
            }
            if cfg.time_format != "epoch_ms" {
              return Err(
                "transforms[\{i}] (builtin): columnar streaming timeseries supports time_format='epoch_ms' only",
              )
            }
            nodes.push(StreamNode::Timeseries(cfg))
            stateful += 1
          }
          "std.aggregate" => {
            let cfg = match @agg_logic.aggregate_parse_config(bytes) {
              Ok(c) => c
              Err(e) => return Err("transforms[\{i}] (builtin): \{e}")
            }
            if !stream_agg_uses_rolling(cfg) && !stream_agg_stats_free(cfg) {
              return Err(
                "transforms[\{i}] (builtin): columnar streaming aggregate supports count-window rolling aggregates and the stats-free collect/last_value/count path; other stats-based count configs use the row engine",
              )
            }
            nodes.push(StreamNode::Aggregate(cfg))
            stateful += 1
          }
          other =>
            return Err(
              "transforms[\{i}] (builtin): operator '\{other}' is not supported by columnar streaming",
            )
        }
      }
      _ =>
        return Err(
          "transforms[\{i}]: this transform type is not supported by columnar streaming (only mbel-record and std.aggregate/std.analytic/std.timeseries builtins)",
        )
    }
  }
  match nodes[0] {
    StreamNode::Record(_) => ()
    _ =>
      return Err(
        "columnar streaming expects mbel-record as the first transform (the prelude is where typed columns are formed)",
      )
  }
  if stateful == 0 {
    return Err(
      "columnar streaming needs at least one supported stateful operator (std.analytic/std.timeseries/std.aggregate)",
    )
  }
  if spec.state is None {
    return Err(
      "columnar streaming stateful chain needs a state topic (spec.state)",
    )
  }
  Ok(StreamPlan::{ nodes, })
}

///|
/// Converts the prelude's records into a typed table. The fast path handles
/// the common unnest prelude; any other shape uses the row record engine once
/// and then converts the rows, refusing column shapes the kernels cannot hold.
fn stream_prelude(
  rs : @spec.RecordSpec,
  records : Array[@protocol.Record],
) -> Result[Table, String] {
  match try_fast_prelude_records(rs, records) {
    Some(t) => return Ok(t)
    None => ()
  }
  let funcs : Array[@transform.RuleFunction] = []
  let rt = match
    @transform.compile_record(rs.filter, rs.project, rs.unnest, rs.key, funcs) {
    Ok(r) => r
    Err(e) => return Err("prelude compile: \{e}")
  }
  let out : Array[@protocol.Record] = []
  for r in records {
    match @transform.apply_record(rt, r) {
      Ok(rows) =>
        for row in rows {
          out.push(row)
        }
      Err(e) => return Err("prelude: \{e}")
    }
  }
  table_of_records(out)
}

///|
/// Serializes a table back into records, preserving each row's record key
/// bytes, timestamp and headers. Numeric formatting matches the offline
/// batch writer and the row engine's JSON number text.
fn table_to_records(t : Table) -> Result[Array[@protocol.Record], String] {
  let prefixes : Array[String] = []
  for i, name in t.names {
    let q = Json::string(name).stringify()
    prefixes.push((if i == 0 { "{" } else { "," }) + q + ":")
  }
  let out : Array[@protocol.Record] = []
  for row in 0..<t.n {
    let sb = StringBuilder::new()
    for j, prefix in prefixes {
      sb.write_string(prefix)
      match t.cols[j] {
        Num(v, ok) =>
          if ok[row] {
            let x = v[row]
            if !stream_is_finite(x) {
              return Err(
                "columnar streaming cannot emit a non-finite number as JSON",
              )
            }
            sb.write_string(x.to_string())
          } else {
            sb.write_string("null")
          }
        Str(s) => sb.write_string(Json::string(s[row]).stringify())
        Arr(a) => {
          sb.write_string("[")
          let row_arr = a[row]
          for k, x in row_arr {
            if k > 0 {
              sb.write_string(",")
            }
            if !stream_is_finite(x) {
              return Err(
                "columnar streaming cannot emit a non-finite number as JSON",
              )
            }
            sb.write_string(x.to_string())
          }
          sb.write_string("]")
        }
      }
    }
    sb.write_string("}")
    out.push(@protocol.Record::{
      timestamp: t.ts[row],
      key: t.key_bytes[row],
      value: @utf8.encode(sb.to_string()),
      headers: t.headers[row],
    })
  }
  Ok(out)
}

///|
/// The unique keys of one call piece, in first-seen order, checking the row
/// engine's key contract (non-empty and valid UTF-8) before any state lookup.
fn stream_piece_keys(
  t : Table,
  start : Int32,
  end : Int32,
) -> Result[Array[String], String] {
  let keys : Array[String] = []
  let seen : Map[String, Bool] = Map([])
  for i in start..<end {
    let raw = t.key_bytes[i]
    if raw.length() == 0 {
      return Err(
        "a stateful operator needs a key on every record (produce --key or a key-setting operator)",
      )
    }
    match (Ok(@utf8.decode(raw[0:raw.length()])) catch { e => Err(e) }) {
      Ok(_) => ()
      Err(_) => return Err("record key is not UTF-8 text")
    }
    let k = t.keys[i]
    match seen.get(k) {
      Some(_) => ()
      None => {
        seen[k] = true
        keys.push(k)
      }
    }
  }
  Ok(keys)
}

///|
fn stream_utf8_key(k : String) -> Bytes {
  @utf8.encode(k)
}

///|
/// One column's analytic state. The struct carries both shapes so a config
/// with mixed lag/acc_sum columns keeps one state map; `cfg.columns[j].op`
/// decides which fields are live.
priv struct AnalyticColState {
  hist : Array[Json]
  mut n : Int64
  mut sum : Double
  mut min : Double
  mut max : Double
}

///|
fn fresh_analytic_states(
  cfg : @an_logic.AnalyticConfig,
) -> Array[AnalyticColState] {
  let out : Array[AnalyticColState] = []
  for _spec in cfg.columns {
    out.push(AnalyticColState::{
      hist: [],
      n: 0L,
      sum: 0.0,
      min: 0.0,
      max: 0.0,
    })
  }
  out
}

///|
fn analytic_states_from_snapshot(
  cfg : @an_logic.AnalyticConfig,
  snap : @an_logic.AnalyticStateSnapshot,
) -> Result[Array[AnalyticColState], String] {
  if snap.slots.length() != cfg.columns.length() {
    return Err("analytic snapshot slot count does not match its config")
  }
  let out : Array[AnalyticColState] = []
  for i, spec in cfg.columns {
    let s = snap.slots[i]
    match spec.op {
      "lag" =>
        out.push(AnalyticColState::{
          hist: s.history.copy(),
          n: 0L,
          sum: 0.0,
          min: 0.0,
          max: 0.0,
        })
      "acc_sum" =>
        out.push(AnalyticColState::{
          hist: [],
          n: s.n,
          sum: s.sum,
          min: s.min,
          max: s.max,
        })
      op =>
        return Err(
          "analytic state op '\{op}' is not supported by columnar streaming",
        )
    }
  }
  Ok(out)
}

///|
fn analytic_snapshot_of_states(
  cfg : @an_logic.AnalyticConfig,
  states : Array[AnalyticColState],
) -> @an_logic.AnalyticStateSnapshot {
  let out : Array[@an_logic.AnalyticSlotSnapshot] = []
  for i, spec in cfg.columns {
    let st = states[i]
    match spec.op {
      "lag" =>
        out.push(@an_logic.AnalyticSlotSnapshot::{
          op: "lag",
          history: st.hist.copy(),
          n: 0L,
          sum: 0.0,
          min: 0.0,
          max: 0.0,
        })
      _ =>
        out.push(@an_logic.AnalyticSlotSnapshot::{
          op: "acc_sum",
          history: [],
          n: st.n,
          sum: st.sum,
          min: st.min,
          max: st.max,
        })
    }
  }
  @an_logic.AnalyticStateSnapshot::{ slots: out, }
}

///|
/// Loads state entries for `new_keys` into `states`, using the operator
/// package's snapshot loader. Missing keys stay absent and get a fresh state
/// when the caller creates one.
fn load_analytic_states(
  states : Map[String, Array[AnalyticColState]],
  entries : Array[@operator.StateEntry],
  cfg : @an_logic.AnalyticConfig,
) -> Result[Unit, String] {
  for entry in entries {
    let key = match
      (Ok(@utf8.decode(entry.key[0:entry.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("state key is not UTF-8 text")
    }
    let text = match
      (Ok(@utf8.decode(entry.value[0:entry.value.length()])) catch {
        e => Err(e)
      }) {
      Ok(text) => text
      Err(_) => return Err("state value for \{key} is not UTF-8 text")
    }
    let snap = match @an_logic.analytic_snapshot_load(cfg, text) {
      Ok(s) => s
      Err(e) => return Err("state for \{key}: \{e}")
    }
    let loaded = match analytic_states_from_snapshot(cfg, snap) {
      Ok(s) => s
      Err(e) => return Err("state for \{key}: \{e}")
    }
    states[key] = loaded
  }
  Ok(())
}

///|
fn stream_analytic(
  t : Table,
  cfg : @an_logic.AnalyticConfig,
  node_idx : Int32,
  env : StreamEnv,
) -> Result[(Table, Array[@operator.StateEntry]), String] {
  let ncols = cfg.columns.length()
  let field_cols : Array[Int32] = []
  let out_vs : Array[Array[Double]] = []
  let out_oks : Array[Array[Bool]] = []
  let seen_aliases : Array[String] = []
  for i, spec in cfg.columns {
    if spec.fields.length() == 0 {
      return Err("analytic column '\{spec.alias}' has no field")
    }
    if table_col_index(t, spec.alias) >= 0 ||
      stream_contains(seen_aliases, spec.alias) {
      return Err(
        "analytic alias '\{spec.alias}' collides with an existing field",
      )
    }
    seen_aliases.push(spec.alias)
    let field = spec.fields[0]
    let idx = table_col_index(t, field)
    if idx < 0 {
      return Err("analytic '\{spec.alias}': field '\{field}' is missing")
    }
    match t.cols[idx] {
      Num(_, _) => ()
      Str(_) | Arr(_) =>
        return Err(
          "analytic '\{spec.alias}': field '\{field}' is not a numeric scalar column",
        )
    }
    field_cols.push(idx)
    out_vs.push(Array::make(t.n, 0.0))
    out_oks.push(Array::make(t.n, false))
  }
  let field_vs : Array[Array[Double]] = []
  let field_oks : Array[Array[Bool]] = []
  for idx in field_cols {
    match t.cols[idx] {
      Num(v, ok) => {
        field_vs.push(v)
        field_oks.push(ok)
      }
      Str(_) | Arr(_) => return Err("analytic field is not numeric")
    }
  }
  let cap = if env.op_batch_records > 0 { env.op_batch_records } else { 64 }
  let updates : Array[@operator.StateEntry] = []
  let states : Map[String, Array[AnalyticColState]] = Map([])
  let mut start = 0
  while start < t.n {
    let end = if start + cap > t.n { t.n } else { start + cap }
    let keys = match stream_piece_keys(t, start, end) {
      Ok(k) => k
      Err(e) => return Err(e)
    }
    let new_keys : Array[String] = []
    for k in keys {
      match states.get(k) {
        Some(_) => ()
        None => new_keys.push(k)
      }
    }
    if new_keys.length() > 0 {
      let entries = match (env.load_state)(node_idx, new_keys) {
        Ok(e) => e
        Err(e) => return Err(e)
      }
      match load_analytic_states(states, entries, cfg) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
    }
    for k in keys {
      match states.get(k) {
        Some(_) => ()
        None => states[k] = fresh_analytic_states(cfg)
      }
    }
    for i in start..<end {
      let k = t.keys[i]
      let st = match states.get(k) {
        Some(s) => s
        None => return Err("columnar streaming lost analytic state for a key")
      }
      for j in 0..<ncols {
        let spec = cfg.columns[j]
        let ok = field_oks[j][i]
        let current = if ok {
          Json::number(field_vs[j][i])
        } else {
          Json::null()
        }
        match spec.op {
          "lag" => {
            let stj = st[j]
            let n = stj.hist.length()
            let at = n - spec.offset
            if at >= 0 {
              match stj.hist[at] {
                Number(x, ..) => {
                  out_vs[j][i] = x
                  out_oks[j][i] = true
                }
                Null => ()
                _ =>
                  return Err(
                    "analytic '\{spec.alias}': lag history is not numeric",
                  )
              }
            } else if spec.has_default {
              match spec.default_value {
                Number(x, ..) => {
                  out_vs[j][i] = x
                  out_oks[j][i] = true
                }
                Null => ()
                _ =>
                  return Err(
                    "analytic '\{spec.alias}': lag default is not numeric",
                  )
              }
            }
            stj.hist.push(current)
            while stj.hist.length() > spec.offset {
              let _ = stj.hist.remove(0)
            }
          }
          "acc_sum" => {
            let stj = st[j]
            match current {
              Number(x, ..) => {
                stj.n += 1L
                stj.sum += x
                if stj.n == 1L {
                  stj.min = x
                  stj.max = x
                } else {
                  if x < stj.min {
                    stj.min = x
                  }
                  if x > stj.max {
                    stj.max = x
                  }
                }
              }
              Null => ()
              _ => return Err("analytic acc_sum field must be numeric or null")
            }
            if stj.n > 0L {
              out_vs[j][i] = stj.sum
              out_oks[j][i] = true
            }
          }
          op =>
            return Err(
              "analytic op '\{op}' is not supported by columnar streaming",
            )
        }
      }
    }
    for k in keys {
      let st = match states.get(k) {
        Some(s) => s
        None => return Err("columnar streaming lost analytic state for a key")
      }
      let snap = analytic_snapshot_of_states(cfg, st)
      let text = match @an_logic.analytic_snapshot_text(cfg, snap) {
        Ok(s) => s
        Err(e) => return Err("analytic state for \{k}: \{e}")
      }
      updates.push(@operator.StateEntry::{
        key: stream_utf8_key(k),
        value: @utf8.encode(text),
      })
    }
    start = end
  }
  for j, spec in cfg.columns {
    append_num_col(t, spec.alias, out_vs[j], out_oks[j])
  }
  Ok((t, updates))
}

///|
/// One key's timeseries state. `has_last` mirrors the row engine's in-memory
/// flag; restored state always starts with it true (the state text carries
/// `last_ts` and per-column `has` flags, which is the durable truth).
priv struct TsColState {
  mut has : Bool
  mut value : Double
  mut ts_ms : Int64
}

///|
priv struct TsKeyState {
  mut has_last : Bool
  mut last_ts : Int64
  cols : Array[TsColState]
}

///|
fn fresh_ts_state(ncols : Int32) -> TsKeyState {
  let cols : Array[TsColState] = []
  for _ in 0..<ncols {
    cols.push(TsColState::{ has: false, value: 0.0, ts_ms: 0L, })
  }
  TsKeyState::{ has_last: false, last_ts: 0L, cols, }
}

///|
fn ts_state_from_snapshot(
  cfg : @ts_logic.TsConfig,
  snap : @ts_logic.TimeseriesStateSnapshot,
) -> Result[TsKeyState, String] {
  if snap.cols.length() != cfg.columns.length() {
    return Err("timeseries snapshot column count does not match its config")
  }
  let cols : Array[TsColState] = []
  for c in snap.cols {
    cols.push(TsColState::{ has: c.has, value: c.value, ts_ms: c.ts_ms, })
  }
  Ok(TsKeyState::{ has_last: true, last_ts: snap.last_ts, cols, })
}

///|
fn ts_snapshot_of_state(
  state : TsKeyState,
) -> @ts_logic.TimeseriesStateSnapshot {
  let cols : Array[@ts_logic.TimeseriesColSnapshot] = []
  for c in state.cols {
    cols.push(@ts_logic.TimeseriesColSnapshot::{
      has: c.has,
      value: c.value,
      ts_ms: c.ts_ms,
    })
  }
  @ts_logic.TimeseriesStateSnapshot::{ last_ts: state.last_ts, cols, }
}

///|
fn stream_timeseries(
  t : Table,
  cfg : @ts_logic.TsConfig,
  node_idx : Int32,
  env : StreamEnv,
) -> Result[(Table, Array[@operator.StateEntry]), String] {
  let ncols = cfg.columns.length()
  let time_idx = table_col_index(t, cfg.time_field)
  if time_idx < 0 {
    return Err("timeseries: time field '\{cfg.time_field}' is missing")
  }
  let (time_v, time_ok) = match t.cols[time_idx] {
    Num(v, ok) => (v, ok)
    Str(_) | Arr(_) =>
      return Err(
        "timeseries: time field '\{cfg.time_field}' must be numeric epoch_ms",
      )
  }
  let field_cols : Array[Int32] = []
  let out_vs : Array[Array[Double]] = []
  let out_oks : Array[Array[Bool]] = []
  let seen_aliases : Array[String] = []
  for spec in cfg.columns {
    if spec.op != "ewma" || spec.has_half_life {
      return Err(
        "timeseries column '\{spec.alias}' is not an alpha EWMA; columnar streaming supports alpha EWMA only",
      )
    }
    if table_col_index(t, spec.alias) >= 0 ||
      stream_contains(seen_aliases, spec.alias) {
      return Err(
        "timeseries alias '\{spec.alias}' collides with an existing field",
      )
    }
    seen_aliases.push(spec.alias)
    let idx = table_col_index(t, spec.field)
    if idx < 0 {
      return Err("timeseries '\{spec.alias}': field '\{spec.field}' is missing")
    }
    match t.cols[idx] {
      Num(_, _) => ()
      Str(_) | Arr(_) =>
        return Err(
          "timeseries '\{spec.alias}': field '\{spec.field}' is not a numeric scalar column",
        )
    }
    field_cols.push(idx)
    out_vs.push(Array::make(t.n, 0.0))
    out_oks.push(Array::make(t.n, false))
  }
  let field_vs : Array[Array[Double]] = []
  let field_oks : Array[Array[Bool]] = []
  for idx in field_cols {
    match t.cols[idx] {
      Num(v, ok) => {
        field_vs.push(v)
        field_oks.push(ok)
      }
      Str(_) | Arr(_) => return Err("timeseries field is not numeric")
    }
  }
  let cap = if env.op_batch_records > 0 { env.op_batch_records } else { 64 }
  let updates : Array[@operator.StateEntry] = []
  let states : Map[String, TsKeyState] = Map([])
  let mut start = 0
  while start < t.n {
    let end = if start + cap > t.n { t.n } else { start + cap }
    let keys = match stream_piece_keys(t, start, end) {
      Ok(k) => k
      Err(e) => return Err(e)
    }
    let new_keys : Array[String] = []
    for k in keys {
      match states.get(k) {
        Some(_) => ()
        None => new_keys.push(k)
      }
    }
    if new_keys.length() > 0 {
      let entries = match (env.load_state)(node_idx, new_keys) {
        Ok(e) => e
        Err(e) => return Err(e)
      }
      for entry in entries {
        let key = match
          (Ok(@utf8.decode(entry.key[0:entry.key.length()])) catch {
            e => Err(e)
          }) {
          Ok(text) => text
          Err(_) => return Err("state key is not UTF-8 text")
        }
        let text = match
          (Ok(@utf8.decode(entry.value[0:entry.value.length()])) catch {
            e => Err(e)
          }) {
          Ok(text) => text
          Err(_) => return Err("state value for \{key} is not UTF-8 text")
        }
        let snap = match @ts_logic.timeseries_ewma_snapshot_load(cfg, text) {
          Ok(s) => s
          Err(e) => return Err("state for \{key}: \{e}")
        }
        let loaded = match ts_state_from_snapshot(cfg, snap) {
          Ok(s) => s
          Err(e) => return Err("state for \{key}: \{e}")
        }
        states[key] = loaded
      }
    }
    for k in keys {
      match states.get(k) {
        Some(_) => ()
        None => states[k] = fresh_ts_state(ncols)
      }
    }
    for i in start..<end {
      let k = t.keys[i]
      if !time_ok[i] {
        return Err("row has no \{cfg.time_field} usable as \{cfg.time_format}")
      }
      let tsv = time_v[i]
      let ts_i = tsv.to_int64()
      if ts_i.to_double() != tsv {
        return Err(
          "time field '\{cfg.time_field}' must be an integer epoch_ms value",
        )
      }
      if ts_i < 0L {
        return Err("event time must be non-negative")
      }
      let st = match states.get(k) {
        Some(s) => s
        None => return Err("columnar streaming lost timeseries state for a key")
      }
      if st.has_last && ts_i < st.last_ts {
        return Err(
          "out-of-order record for key '\{k}': event time \{ts_i} is earlier than \{st.last_ts}",
        )
      }
      for j in 0..<ncols {
        let spec = cfg.columns[j]
        if field_oks[j][i] {
          let x = field_vs[j][i]
          let cs = st.cols[j]
          if !cs.has {
            cs.has = true
            cs.value = x
            cs.ts_ms = ts_i
            out_vs[j][i] = x
            out_oks[j][i] = true
          } else {
            let next = spec.alpha * x + (1.0 - spec.alpha) * cs.value
            if !stream_is_finite(next) {
              return Err(
                "column '\{spec.alias}': field '\{spec.field}' produced a non-finite EWMA",
              )
            }
            cs.value = next
            cs.ts_ms = ts_i
            out_vs[j][i] = next
            out_oks[j][i] = true
          }
        }
      }
      st.has_last = true
      st.last_ts = ts_i
    }
    for k in keys {
      let st = match states.get(k) {
        Some(s) => s
        None => return Err("columnar streaming lost timeseries state for a key")
      }
      let text = match
        @ts_logic.timeseries_ewma_snapshot_text(cfg, ts_snapshot_of_state(st)) {
        Ok(s) => s
        Err(e) => return Err("timeseries state for \{k}: \{e}")
      }
      updates.push(@operator.StateEntry::{
        key: stream_utf8_key(k),
        value: @utf8.encode(text),
      })
    }
    start = end
  }
  for j, spec in cfg.columns {
    append_num_col(t, spec.alias, out_vs[j], out_oks[j])
  }
  Ok((t, updates))
}

///|
fn stream_json_safe(text : String) -> Bool {
  for c in text {
    if c == '"' || c == '\\' || c.to_int() < 0x20 {
      return false
    }
  }
  true
}

///|
/// One key's count-window state: the sequence number plus retained event rows,
/// exactly the data the row engine stores in its state JSON.
priv struct AggKeyState {
  mut seq : Int64
  events : Array[Array[Json]]
}

///|
fn stream_agg_value(
  agg : @agg_logic.AggSpec,
  events : Array[Array[Json]],
  scratch : Array[Double],
) -> (Double, Bool) {
  let len = events.length()
  let (start, rows) = if agg.span > 0L && agg.span < len.to_int64() {
    (len - agg.span.to_int(), agg.span.to_int())
  } else {
    (0, len)
  }
  if agg.op == "count" && agg.field_idx < 0 {
    return (rows.to_double(), true)
  }
  let fidx = agg.field_idx.to_int()
  if fidx < 0 || fidx >= (if len == 0 { 0 } else { events[0].length() }) {
    return (0.0, false)
  }
  if agg.op == "last_value" {
    let mut ri = start + rows - 1
    while ri >= start {
      match events[ri][fidx] {
        Number(x, ..) => return (x, true)
        _ => ()
      }
      ri -= 1
    }
    return (0.0, false)
  }
  let mut n = 0
  let stop = start + rows
  for ri in start..<stop {
    match events[ri][fidx] {
      Number(x, ..) => {
        scratch[n] = x
        n += 1
      }
      _ => ()
    }
  }
  @agg_logic.rolling_scalar_value(agg.op, scratch, 0, n, agg.p, agg.offset)
}

///|
/// Collects one field over the selected events for a count window, in arrival
/// order and skipping nulls (the row engine's collect semantics).
fn stream_agg_array(
  agg : @agg_logic.AggSpec,
  events : Array[Array[Json]],
) -> Array[Double] {
  let len = events.length()
  let (start, rows) = if agg.span > 0L && agg.span < len.to_int64() {
    (len - agg.span.to_int(), agg.span.to_int())
  } else {
    (0, len)
  }
  let fidx = agg.field_idx.to_int()
  let out : Array[Double] = []
  if fidx < 0 || (len > 0 && fidx >= events[0].length()) {
    return out
  }
  let stop = start + rows
  for ri in start..<stop {
    match events[ri][fidx] {
      Number(x, ..) => out.push(x)
      _ => ()
    }
  }
  out
}

///|
fn stream_aggregate(
  t : Table,
  cfg : @agg_logic.AggConfig,
  node_idx : Int32,
  env : StreamEnv,
) -> Result[(Table, Array[@operator.StateEntry]), String] {
  let nfields = cfg.fields.length()
  let field_cols : Array[Int32] = []
  for f in cfg.fields {
    let idx = table_col_index(t, f)
    if idx < 0 {
      return Err("aggregate: field '\{f}' is missing")
    }
    match t.cols[idx] {
      Num(_, _) => ()
      Str(_) | Arr(_) =>
        return Err("aggregate: field '\{f}' is not a numeric scalar column")
    }
    field_cols.push(idx)
  }
  let field_vs : Array[Array[Double]] = []
  let field_oks : Array[Array[Bool]] = []
  for idx in field_cols {
    match t.cols[idx] {
      Num(v, ok) => {
        field_vs.push(v)
        field_oks.push(ok)
      }
      Str(_) | Arr(_) => return Err("aggregate field is not numeric")
    }
  }
  let scratch : Array[Double] = Array::make(
    if cfg.count_size > 1024L {
      1024
    } else {
      cfg.count_size.to_int()
    },
    0.0,
  )
  let cap = if env.op_batch_records > 0 { env.op_batch_records } else { 64 }
  let updates : Array[@operator.StateEntry] = []
  let ws_v : Array[Double] = []
  let we_v : Array[Double] = []
  let groups_out : Array[String] = []
  let keys_out : Array[String] = []
  let key_bytes_out : Array[Bytes] = []
  let ts_out : Array[Int64] = []
  let headers_out : Array[Array[(Bytes, Bytes)]] = []
  let agg_v : Array[Array[Double]] = []
  let agg_ok : Array[Array[Bool]] = []
  let agg_arr : Array[Array[Array[Double]]] = []
  for _ in cfg.aggregates {
    agg_v.push([])
    agg_ok.push([])
    agg_arr.push([])
  }
  let _rolling = stream_agg_uses_rolling(cfg)
  let states : Map[String, AggKeyState] = Map([])
  let mut start = 0
  while start < t.n {
    let end = if start + cap > t.n { t.n } else { start + cap }
    let keys = match stream_piece_keys(t, start, end) {
      Ok(k) => k
      Err(e) => return Err(e)
    }
    let new_keys : Array[String] = []
    for k in keys {
      match states.get(k) {
        Some(_) => ()
        None => new_keys.push(k)
      }
    }
    if new_keys.length() > 0 {
      let entries = match (env.load_state)(node_idx, new_keys) {
        Ok(e) => e
        Err(e) => return Err(e)
      }
      for entry in entries {
        let key = match
          (Ok(@utf8.decode(entry.key[0:entry.key.length()])) catch {
            e => Err(e)
          }) {
          Ok(text) => text
          Err(_) => return Err("state key is not UTF-8 text")
        }
        let text = match
          (Ok(@utf8.decode(entry.value[0:entry.value.length()])) catch {
            e => Err(e)
          }) {
          Ok(text) => text
          Err(_) => return Err("state value for \{key} is not UTF-8 text")
        }
        let snap = match @agg_logic.aggregate_count_snapshot_load(cfg, text) {
          Ok(s) => s
          Err(e) => return Err("state for \{key}: \{e}")
        }
        let events : Array[Array[Json]] = []
        for row in snap.events {
          events.push(row.copy())
        }
        states[key] = AggKeyState::{ seq: snap.seq, events, }
      }
    }
    for k in keys {
      match states.get(k) {
        Some(_) => ()
        None => states[k] = AggKeyState::{ seq: 0L, events: [], }
      }
    }
    for i in start..<end {
      let k = t.keys[i]
      if !stream_json_safe(k) {
        return Err("record key is not JSON-safe text")
      }
      let st = match states.get(k) {
        Some(s) => s
        None => return Err("columnar streaming lost aggregate state for a key")
      }
      let vals : Array[Json] = []
      for j in 0..<nfields {
        if field_oks[j][i] {
          vals.push(Json::number(field_vs[j][i]))
        } else {
          vals.push(Json::null())
        }
      }
      st.seq += 1L
      st.events.push(vals)
      while st.events.length().to_int64() > cfg.count_size {
        let _ = st.events.remove(0)
      }
      if st.seq >= cfg.count_size && st.seq % cfg.count_interval == 0L {
        let wstart = st.seq - cfg.count_size
        ws_v.push(wstart.to_double())
        we_v.push(st.seq.to_double())
        groups_out.push(k)
        keys_out.push("\{k}@\{wstart}")
        key_bytes_out.push(@utf8.encode("\{k}@\{wstart}"))
        ts_out.push(t.ts[i])
        headers_out.push(t.headers[i])
        for j, agg in cfg.aggregates {
          if agg.op == "collect" {
            agg_arr[j].push(stream_agg_array(agg, st.events))
          } else {
            let (val, ok) = stream_agg_value(agg, st.events, scratch)
            agg_v[j].push(val)
            agg_ok[j].push(ok)
          }
        }
      }
    }
    for k in keys {
      let st = match states.get(k) {
        Some(s) => s
        None => return Err("columnar streaming lost aggregate state for a key")
      }
      let snap = @agg_logic.AggregateCountSnapshot::{
        seq: st.seq,
        events: st.events,
      }
      let text = match @agg_logic.aggregate_count_snapshot_text(cfg, snap) {
        Ok(s) => s
        Err(e) => return Err("aggregate state for \{k}: \{e}")
      }
      updates.push(@operator.StateEntry::{
        key: stream_utf8_key(k),
        value: @utf8.encode(text),
      })
    }
    start = end
  }
  let out_n = ws_v.length()
  let ws_ok : Array[Bool] = Array::make(out_n, true)
  let we_ok : Array[Bool] = Array::make(out_n, true)
  let names : Array[String] = ["window_start", "window_end", "group"]
  let cols : Array[Col] = [
    Col::Num(ws_v, ws_ok),
    Col::Num(we_v, we_ok),
    Col::Str(groups_out),
  ]
  for j, agg in cfg.aggregates {
    names.push(agg.alias)
    if agg.op == "collect" {
      cols.push(Col::Arr(agg_arr[j]))
    } else {
      cols.push(Col::Num(agg_v[j], agg_ok[j]))
    }
  }
  Ok(
    (
      Table::{
        n: out_n,
        names,
        cols,
        keys: keys_out,
        key_bytes: key_bytes_out,
        ts: ts_out,
        headers: headers_out,
      },
      updates,
    ),
  )
}

///|
/// Runs a streaming plan over one pulled batch. The returned state updates
/// are ordered exactly like the row engine's staged entries (node order, then
/// call-piece order, then first-seen key order) and are staged by the host
/// only after this whole chain succeeds.
pub fn run_stream(
  plan : StreamPlan,
  records : Array[@protocol.Record],
  env : StreamEnv,
  timed : Bool,
) -> Result[StreamBatch, String] {
  let node_count = plan.nodes.length()
  let node_ms : Array[Int64] = []
  if records.length() == 0 {
    if timed {
      for _ in 0..<node_count {
        node_ms.push(0L)
      }
    }
    return Ok(StreamBatch::{ records: [], state_updates: [], node_ms, })
  }
  let first = match plan.nodes[0] {
    StreamNode::Record(rs) => rs
    _ => return Err("columnar streaming plan does not start with mbel-record")
  }
  let t0 = if timed { stream_now_ms() } else { 0L }
  let mut table = match stream_prelude(first, records) {
    Ok(t) => t
    Err(e) => return Err(e)
  }
  if timed {
    node_ms.push(stream_now_ms() - t0)
  }
  let state_updates : Array[StreamStateUpdate] = []
  for idx in 1..<node_count {
    let started = if timed { stream_now_ms() } else { 0L }
    if table.n == 0 {
      if timed {
        node_ms.push(0L)
      }
      continue
    }
    match plan.nodes[idx] {
      StreamNode::Record(rs) =>
        match apply_record_transform(table, rs) {
          Ok(t) => table = t
          Err(e) => return Err("transforms[\{idx}]: \{e}")
        }
      StreamNode::Analytic(cfg) =>
        match stream_analytic(table, cfg, idx, env) {
          Ok((t, updates)) => {
            table = t
            if updates.length() > 0 {
              state_updates.push(StreamStateUpdate::{
                node_index: idx,
                entries: updates,
              })
            }
          }
          Err(e) => return Err("transforms[\{idx}]: \{e}")
        }
      StreamNode::Timeseries(cfg) =>
        match stream_timeseries(table, cfg, idx, env) {
          Ok((t, updates)) => {
            table = t
            if updates.length() > 0 {
              state_updates.push(StreamStateUpdate::{
                node_index: idx,
                entries: updates,
              })
            }
          }
          Err(e) => return Err("transforms[\{idx}]: \{e}")
        }
      StreamNode::Aggregate(cfg) =>
        match stream_aggregate(table, cfg, idx, env) {
          Ok((t, updates)) => {
            table = t
            if updates.length() > 0 {
              state_updates.push(StreamStateUpdate::{
                node_index: idx,
                entries: updates,
              })
            }
          }
          Err(e) => return Err("transforms[\{idx}]: \{e}")
        }
    }
    if timed {
      node_ms.push(stream_now_ms() - started)
    }
  }
  let out = match table_to_records(table) {
    Ok(r) => r
    Err(e) => return Err(e)
  }
  Ok(StreamBatch::{ records: out, state_updates, node_ms, })
}
