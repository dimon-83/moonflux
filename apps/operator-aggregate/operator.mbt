// SPDX-License-Identifier: Apache-2.0
// ABI v1 + v3 + watermark surface of the windowed aggregate operator.
// The config contract, window/state logic, state JSON and the batch
// decision live in apps/operator-aggregate-logic/aggregate.mbt (shared
// with the native wrapper); this file is only the wasm envelope.

///|
priv struct ConfigCell {
  mut cfg : @agg_logic.AggConfig?
}

///|
let config_cell : ConfigCell = ConfigCell::{ cfg: None, }

///|
pub fn mf_op_abi_version() -> Int32 {
  @sdk.abi_version()
}

///|
pub fn mf_op_alloc_input(len : Int32) -> Bytes {
  @sdk.alloc_input(len)
}

///|
pub fn mf_op_init(config : Bytes) -> Int32 {
  // operator verify/describe/list call init with "{}" to prove the ABI loads.
  // A real pipeline always passes the compiled rule config; an unconfigured
  // instance is accepted here and refused by name at mf_op_state_apply.
  let raw = match @sdk.parse_config(config) {
    Ok(raw) => raw
    Err(_) => return -1
  }
  if raw.length() == 0 {
    config_cell.cfg = Some(@agg_logic.aggregate_default_config())
    return 0
  }
  match @agg_logic.aggregate_parse_config(config) {
    Ok(cfg) => {
      config_cell.cfg = Some(cfg)
      0
    }
    Err(_) => -1
  }
}

///|
pub fn mf_op_process(input : Bytes) -> Bytes {
  let refusing = @sdk.GuestOperator::{
    name: "aggregate",
    process: fn(_records) {
      Err(
        "this operator keeps state: it is called through mf_op_state_apply (ABI v3), not mf_op_process",
      )
    },
  }
  let _ = @sdk.run_buffered(refusing, input)
  @sdk.buffered_output()
}

///|
pub fn mf_op_output_len() -> Int32 {
  @sdk.output_len()
}

///|
pub fn mf_op_last_status() -> Int32 {
  @sdk.last_status()
}

///|
pub fn mf_op_last_error() -> Bytes {
  @sdk.last_error_bytes()
}

///|
pub fn mf_op_watermark_abi_version() -> Int32 {
  @sdk.watermark_abi_version()
}

///|
pub fn mf_op_state_abi_version() -> Int32 {
  @sdk.state_abi_version()
}

///|
pub fn mf_op_state_apply(input : Bytes) -> Bytes {
  let run = @sdk.GuestStatefulOperator::{
    name: "aggregate",
    process: fn(state_in, records) {
      match config_cell.cfg {
        Some(cfg) => @agg_logic.aggregate_process(cfg, state_in, records)
        None => Err("mf_op_init was not called before mf_op_state_apply")
      }
    },
  }
  let _ = @sdk.run_stateful(run, input)
  @sdk.buffered_output()
}

///|
fn main {
  let _ = mf_op_state_abi_version()
}
