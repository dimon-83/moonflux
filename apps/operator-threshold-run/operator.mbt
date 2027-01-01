// SPDX-License-Identifier: Apache-2.0
// ABI v1 + v3 surface of the consecutive-threshold operator. The config
// contract, run-state encoding, alert JSON and batch decision live in
// apps/operator-logic/threshold_run.mbt (shared with the native wrapper);
// this file is only the wasm envelope around them.

///|
priv struct ConfigCell {
  mut cfg : @logic.ThresholdConfig?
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
    config_cell.cfg = Some(@logic.threshold_default_config())
    return 0
  }
  match @logic.threshold_parse_config(config) {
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
    name: "threshold-run",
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
pub fn mf_op_state_abi_version() -> Int32 {
  @sdk.state_abi_version()
}

///|
pub fn mf_op_state_apply(input : Bytes) -> Bytes {
  let run = @sdk.GuestStatefulOperator::{
    name: "threshold-run",
    process: fn(state_in, records) {
      match config_cell.cfg {
        Some(cfg) => @logic.threshold_process(cfg, state_in, records)
        None => Err("mf_op_init was not called before mf_op_state_apply")
      }
    },
  }
  let _ = @sdk.run_stateful(run, input)
  @sdk.buffered_output()
}

///|
pub fn mf_op_watermark_abi_version() -> Int32 {
  @sdk.watermark_abi_version()
}

///|
fn main {
  let _ = mf_op_state_abi_version()
}
