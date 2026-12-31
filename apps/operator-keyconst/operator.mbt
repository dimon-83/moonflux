// SPDX-License-Identifier: Apache-2.0
// ABI v1 surface of the constant-key stamper. The config contract and
// record semantics live in apps/operator-logic (shared with the native
// wrapper); this file is only the wasm envelope around them.

///|
priv struct Holder {
  mut cfg : @logic.KeyConstConfig?
}

///|
let state : Holder = Holder::{ cfg: None, }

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
  let cfg = match @sdk.parse_config(config) {
    Ok(cfg) => cfg
    Err(_) => return -1
  }
  match @logic.KeyConstConfig::parse(cfg) {
    Ok(parsed) => {
      state.cfg = Some(parsed)
      0
    }
    Err(_) => -1
  }
}

///|
pub fn mf_op_process(input : Bytes) -> Bytes {
  let stamper = @sdk.GuestOperator::{
    name: "keyconst",
    process: fn(records) {
      match state.cfg {
        Some(cfg) => cfg.process(records)
        None => Err("keyconst was not initialized")
      }
    },
  }
  let _ = @sdk.run_buffered(stamper, input)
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
fn main {
  let _ = mf_op_abi_version()
}
