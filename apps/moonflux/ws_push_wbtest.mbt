// SPDX-License-Identifier: Apache-2.0
// White-box tests for the ws-push argument and text-validation contracts.

///|
test "ws-push --from parses end, beginning and explicit offsets" {
  match ws_push_from_offset("end") {
    Ok(None) => ()
    _ => abort("end should be a source-relative position")
  }
  match ws_push_from_offset("beginning") {
    Ok(None) => ()
    _ => abort("beginning should be a source-relative position")
  }
  match ws_push_from_offset("offset:7") {
    Ok(Some(offset)) => assert_eq(offset, 7L)
    _ => abort("offset:7 should parse to an explicit offset")
  }
  assert_true(ws_push_from_offset("offset:-1") is Err(_))
  assert_true(ws_push_from_offset("eventually") is Err(_))
  assert_true(ws_push_from_offset("offset:") is Err(_))
}

///|
test "ws-push resolves beginning/end from the source and rejects bad positions" {
  match ws_push_resolve_from("beginning", 11L, 42L) {
    Ok(offset) => assert_eq(offset, 11L)
    Err(e) => abort("beginning failed: \{e}")
  }
  match ws_push_resolve_from("end", 11L, 42L) {
    Ok(offset) => assert_eq(offset, 42L)
    Err(e) => abort("end failed: \{e}")
  }
  match ws_push_resolve_from("offset:13", 11L, 42L) {
    Ok(offset) => assert_eq(offset, 13L)
    Err(e) => abort("offset failed: \{e}")
  }
  assert_true(ws_push_resolve_from("eventually", 11L, 42L) is Err(_))
}

///|
test "ws-push text mode refuses a non-UTF-8 record before queueing" {
  let bad : Array[@log.LogEntry] = [
    @log.LogEntry::{
      offset: 0L,
      record: @protocol.Record::{
        timestamp: 0L,
        key: b"",
        value: b"\xff\xfe",
        headers: [],
      },
    },
  ]
  match ws_push_send_entries([], bad, "text") {
    Err(e) => assert_true(e.contains("not valid UTF-8 for --frame text"))
    Ok(_) => abort("invalid UTF-8 was accepted in text push mode")
  }
  let good : Array[@log.LogEntry] = [
    @log.LogEntry::{
      offset: 0L,
      record: @protocol.Record::{
        timestamp: 0L,
        key: b"",
        value: b"ok",
        headers: [],
      },
    },
  ]
  match ws_push_send_entries([], good, "text") {
    Ok(None) => ()
    _ => abort("valid text with no subscribers should be a no-op")
  }
}
