// SPDX-License-Identifier: Apache-2.0
// ABI v1 + v3 surface of the keyed counter. The state/counting semantics
// live in apps/operator-logic (shared with the native wrapper); this
// file is only the wasm envelope around them.

///|
priv struct ConfigCell {
  mut cfg : @logic.CounterConfig?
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
  match @logic.counter_config_from_bytes(config) {
    Ok(cfg) => {
      config_cell.cfg = Some(cfg)
      0
    }
    Err(_) => -1
  }
}

///|
/// The batch entry point exists because every ABI v1 module has it, but a
/// stateful operator must not silently run stateless: this refuses, by
/// name, and the host picks mf_op_state_apply from the v3 pair instead.
pub fn mf_op_process(input : Bytes) -> Bytes {
  let refusing = @sdk.GuestOperator::{
    name: "counter",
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
  let counter = @sdk.GuestStatefulOperator::{
    name: "counter",
    process: fn(state_in, records) {
      match config_cell.cfg {
        Some(cfg) => @logic.counter_process_with_config(cfg, state_in, records)
        None => Err("mf_op_init was not called before mf_op_state_apply")
      }
    },
  }
  let _ = @sdk.run_stateful(counter, input)
  @sdk.buffered_output()
}

///|
pub fn mf_op_watermark_abi_version() -> Int32 {
  @sdk.watermark_abi_version()
}

///|
/// The executable-package stub: a wasm guest has no entry point the host
/// calls, so main only has to exist (the same shape every operator module
/// in this repository uses).
fn main {
  let _ = mf_op_state_abi_version()
}
