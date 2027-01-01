// SPDX-License-Identifier: Apache-2.0
// apps/operator-native: trusted builtin operators compiled into the
// moonflux binary (the "native" runtime).
//
// Why this exists: the wasm path pays a wasmtime instance, artifact
// lookup and a fuel meter for every operator. Trusted operators that
// ship with the platform can instead be plain MoonBit functions linked
// into the executable. The trade is explicit: native code is as trusted
// as the rest of the host (review + tests), so there is no wasm fuel
// meter here and no dynamic loading. Untrusted code MUST keep using the
// wasm ABI; a spec can only name a builtin that is compiled in AND
// declared in the operator catalog.
//
// The operator logic itself lives in apps/operator-logic, shared with
// the wasm guest wrappers. This package only owns construction and the
// (state, records) adapter the host calls.
//
// The processing interface mirrors the stateful guest contract
// (state entries in, state entries + records out) so the host has one
// shape for stateless and stateful native operators.

///|
/// One constructed native operator instance. Construction (including
/// config validation) happens once at apply/compile time; `process` is
/// the per-batch transform. Instances are per compiled node, never
/// shared across threads.
pub(all) struct NativeOperator {
  id : String
  version : String
  /// True when the operator reads/writes keyed state. A stateful native
  /// node requires a state topic exactly like a wasm stateful node.
  has_state : Bool
  /// True when the operator understands the host-injected reserved
  /// watermark/finish control record (the wasm side declares this by
  /// exporting mf_op_watermark_abi_version).
  has_watermark : Bool
  process : (Array[@operator.StateEntry], Array[@protocol.Record]) -> Result[
    (Array[@operator.StateEntry], Array[@protocol.Record]),
    String,
  ]
}

///|
/// The single table of builtin operators compiled into this binary. It
/// is the source of truth for "is it compiled in"; the catalog's
/// `runtime` field is metadata and must agree with it. Constructor
/// coverage is pinned by the match in `native_operator_create`.
fn native_operator_versions() -> Array[(String, String)] {
  [
    ("std.aggregate", "1.0.0"),
    ("std.analytic", "1.0.0"),
    ("std.counter", "1.0.0"),
    ("std.dedupe", "1.0.0"),
    ("std.filter", "1.0.0"),
    ("std.identity", "1.0.0"),
    ("std.keyconst", "1.0.0"),
    ("std.keyfield", "1.0.0"),
    ("std.predicate", "1.0.0"),
    ("std.threshold-run", "1.0.0"),
    ("std.timeseries", "1.0.0"),
    ("std.timeout", "1.0.0"),
    ("std.upper", "1.0.0"),
  ]
}

///|
fn native_operator_version(id : String) -> String? {
  for entry in native_operator_versions() {
    if entry.0 == id {
      return Some(entry.1)
    }
  }
  None
}

///|
/// True only when `id@version` names an operator actually compiled into
/// this binary. Used by the host before a builtin transform may run.
pub fn native_operator_supported(id : String, version : String) -> Bool {
  match native_operator_version(id) {
    Some(v) => v == version
    None => false
  }
}

///|
/// All builtin operators compiled into this binary, as `(id, version)`
/// pairs in id order. `operator list` uses this to report builtins even
/// when no wasm artifact exists.
pub fn native_operator_ids() -> Array[(String, String)] {
  native_operator_versions()
}

///|
/// Wraps a stateless per-batch function in the common (state, records)
/// interface. Only stateless operators use this in the first slice.
fn stateless_operator(
  id : String,
  version : String,
  process : (Array[@protocol.Record]) -> Result[Array[@protocol.Record], String],
) -> NativeOperator {
  let wrapped = fn(_state, records) {
    match process(records) {
      Ok(out) => Ok(([], out))
      Err(e) => Err(e)
    }
  }
  NativeOperator::{
    id,
    version,
    has_state: false,
    has_watermark: false,
    process: wrapped,
  }
}

///|
fn parse_builtin_config(config : String) -> Result[Map[String, Json], String] {
  match @sdk.parse_config(@utf8.encode(config)) {
    Ok(cfg) => Ok(cfg)
    Err(e) => Err("config: \{e}")
  }
}

///|
/// Constructs a builtin operator from its catalog id/version and the
/// config text passed through by the spec (already a JSON object).
/// Unknown ids, wrong versions and invalid configs are refused by name
/// here, at apply time.
pub fn native_operator_create(
  id : String,
  version : String,
  config : String,
) -> Result[NativeOperator, String] {
  if !native_operator_supported(id, version) {
    return Err(
      "not compiled into this binary as a native operator: \{id}@\{version}",
    )
  }
  let cfg = match parse_builtin_config(config) {
    Ok(cfg) => cfg
    Err(e) => return Err(e)
  }
  match id {
    "std.identity" => {
      // the wasm identity accepts any object config and ignores it; the
      // native wrapper keeps that contract rather than tightening it
      let op = @sdk.identity()
      Ok(stateless_operator(id, version, op.process))
    }
    "std.upper" => {
      // same contract as operator-upper: any JSON object config is ignored
      let op = @sdk.uppercase()
      Ok(stateless_operator(id, version, op.process))
    }
    "std.keyconst" =>
      match @logic.KeyConstConfig::parse(cfg) {
        Ok(c) => {
          let run = fn(records) { c.process(records) }
          Ok(stateless_operator(id, version, run))
        }
        Err(e) => Err(e)
      }
    "std.filter" =>
      match @logic.FilterConfig::parse(cfg) {
        Ok(c) => {
          let run = fn(records) { c.process(records) }
          Ok(stateless_operator(id, version, run))
        }
        Err(e) => Err(e)
      }
    "std.predicate" =>
      match @logic.PredicateConfig::parse(cfg) {
        Ok(c) => {
          let run = fn(records) { c.process(records) }
          Ok(stateless_operator(id, version, run))
        }
        Err(e) => Err(e)
      }
    "std.keyfield" =>
      match @logic.KeyFieldConfig::parse(cfg) {
        Ok(c) => {
          let run = fn(records) { c.process(records) }
          Ok(stateless_operator(id, version, run))
        }
        Err(e) => Err(e)
      }
    "std.aggregate" => {
      // Empty config is accepted at construction and refused by the process
      // ("aggregate is not configured"), the same init contract as wasm.
      let bare = match @sdk.parse_config(@utf8.encode(config)) {
        Ok(raw) => raw.length() == 0
        Err(e) => return Err("config: \{e}")
      }
      let aggregate_config = if bare {
        @agg_logic.aggregate_default_config()
      } else {
        match @agg_logic.aggregate_parse_config(@utf8.encode(config)) {
          Ok(cfg) => cfg
          Err(e) => return Err(e)
        }
      }
      Ok(NativeOperator::{
        id,
        version,
        has_state: true,
        has_watermark: true,
        process: fn(state_in, records) {
          @agg_logic.aggregate_process(aggregate_config, state_in, records)
        },
      })
    }
    "std.analytic" => {
      // Empty config is accepted at construction and refused by the process
      // ("analytic is not configured"), the same init contract as wasm.
      let bare = match @sdk.parse_config(@utf8.encode(config)) {
        Ok(raw) => raw.length() == 0
        Err(e) => return Err("config: \{e}")
      }
      let analytic_config = if bare {
        @analytic_logic.analytic_default_config()
      } else {
        match @analytic_logic.analytic_parse_config(@utf8.encode(config)) {
          Ok(cfg) => cfg
          Err(e) => return Err(e)
        }
      }
      Ok(NativeOperator::{
        id,
        version,
        has_state: true,
        has_watermark: false,
        process: fn(state_in, records) {
          @analytic_logic.analytic_process(analytic_config, state_in, records)
        },
      })
    }
    "std.timeseries" => {
      let ts_config = match
        @ts_logic.timeseries_parse_config(@utf8.encode(config)) {
        Ok(cfg) => cfg
        Err(e) => return Err(e)
      }
      Ok(NativeOperator::{
        id,
        version,
        has_state: true,
        has_watermark: false,
        process: fn(state_in, records) {
          @ts_logic.timeseries_process(ts_config, state_in, records)
        },
      })
    }
    "std.dedupe" => {
      let dedupe_config = match
        @logic.dedupe_config_from_bytes(@utf8.encode(config)) {
        Ok(c) => c
        Err(e) => return Err(e)
      }
      Ok(NativeOperator::{
        id,
        version,
        has_state: true,
        has_watermark: true,
        process: fn(state_in, records) {
          @logic.dedupe_process_with_config(dedupe_config, state_in, records)
        },
      })
    }
    "std.counter" => {
      let counter_config = match
        @logic.counter_config_from_bytes(@utf8.encode(config)) {
        Ok(c) => c
        Err(e) => return Err(e)
      }
      Ok(NativeOperator::{
        id,
        version,
        has_state: true,
        has_watermark: true,
        process: fn(state_in, records) {
          @logic.counter_process_with_config(counter_config, state_in, records)
        },
      })
    }
    "std.threshold-run" => {
      // An empty config is accepted at construction and refused by the
      // process ("threshold-run is not configured"), matching the wasm
      // init contract used by operator verify/list.
      let bare = match @sdk.parse_config(@utf8.encode(config)) {
        Ok(raw) => raw.length() == 0
        Err(e) => return Err("config: \{e}")
      }
      let threshold_config = if bare {
        @logic.threshold_default_config()
      } else {
        match @logic.threshold_parse_config(@utf8.encode(config)) {
          Ok(cfg) => cfg
          Err(e) => return Err(e)
        }
      }
      Ok(NativeOperator::{
        id,
        version,
        has_state: true,
        has_watermark: false,
        process: fn(state_in, records) {
          @logic.threshold_process(threshold_config, state_in, records)
        },
      })
    }
    "std.timeout" => {
      // Empty config is accepted at construction and refused by the process
      // ("timeout is not configured ..."), the same init contract as the
      // other native stateful operators.
      let bare = match @sdk.parse_config(@utf8.encode(config)) {
        Ok(raw) => raw.length() == 0
        Err(e) => return Err("config: \{e}")
      }
      let timeout_config = if bare {
        @timeout_logic.timeout_default_config()
      } else {
        match @timeout_logic.timeout_parse_config(@utf8.encode(config)) {
          Ok(cfg) => cfg
          Err(e) => return Err(e)
        }
      }
      Ok(NativeOperator::{
        id,
        version,
        has_state: true,
        has_watermark: true,
        process: fn(state_in, records) {
          @timeout_logic.timeout_process(timeout_config, state_in, records)
        },
      })
    }
    _ =>
      Err(
        "no native implementation for '\{id}' in this binary (compiled-in operators: \{native_operator_ids().map(fn(p) { p.0 }).join(", ")})",
      )
  }
}
