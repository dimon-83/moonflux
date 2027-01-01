// SPDX-License-Identifier: Apache-2.0
// ABI v1 + v3 surface of the timeseries operator. The config contract,
// state JSON and per-batch computation live in
// apps/operator-timeseries-logic (shared with the native wrapper); this
// file is only the wasm envelope around them.

///|
priv struct ConfigCell {
  mut cfg : @ts_logic.TsConfig?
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
  // Unlike analytic/aggregate, timeseries has always refused an empty config
  // at init (time_field and columns are both required); keep that contract.
  match @ts_logic.timeseries_parse_config(config) {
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
    name: "timeseries",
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
    name: "timeseries",
    process: fn(state_in, records) {
      match config_cell.cfg {
        Some(cfg) => @ts_logic.timeseries_process(cfg, state_in, records)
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
