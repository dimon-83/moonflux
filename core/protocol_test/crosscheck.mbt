// SPDX-License-Identifier: Apache-2.0
// Blackbox golden-vector crosschecks for core/protocol.
// Imports live in moon.pkg; vectors come from vectors_gen.mbt.

///|
test "golden vectors: encoder reproduces pinned bytes" {
  for c in vector_cases {
    let records = match @protocol.records_from_json(c.records_json) {
      Ok(records) => records
      Err(e) => abort("vector \{c.name}: bad records spec: \{e}")
    }
    let expected = match @codec.hex_decode(c.hex) {
      Ok(data) => data
      Err(e) => abort("vector \{c.name}: bad hex: \{e}")
    }
    let encoded = @protocol.encode_frame(c.base_offset, records)
    assert_true(encoded == expected, msg="vector \{c.name}: encoder drift")
  }
}

///|
test "golden vectors: decoder recovers records from pinned bytes" {
  for c in vector_cases {
    let records = match @protocol.records_from_json(c.records_json) {
      Ok(records) => records
      Err(e) => abort("vector \{c.name}: bad records spec: \{e}")
    }
    let expected = match @codec.hex_decode(c.hex) {
      Ok(data) => data
      Err(e) => abort("vector \{c.name}: bad hex: \{e}")
    }
    match @protocol.decode_frame_strict(expected) {
      Ok(batch) => {
        assert_true(
          batch.base_offset == c.base_offset,
          msg="vector \{c.name}: base offset mismatch",
        )
        assert_true(
          batch.records == records,
          msg="vector \{c.name}: records mismatch",
        )
      }
      Err(e) => abort("vector \{c.name}: decode failed: \{e}")
    }
  }
}

///|
test "survivor digest folds surviving records by offset, not by frame layout" {
  let a = @protocol.Record::{
    timestamp: 1L,
    key: b"k",
    value: b"v",
    headers: [],
  }
  let (c1, o1) = @protocol.survivor_digest_step(0U, 0U, 0L, a)
  let (c2, o2) = @protocol.survivor_digest_step(c1, o1, 5L, a)
  // the same records fed in the same offset order give the same pair
  let (c3, o3) = @protocol.survivor_digest_step(0U, 0U, 0L, a)
  assert_eq(c3, c1)
  assert_eq(o3, o1)
  assert_true(c2 != c1 && o2 != o1)
  // a different record body changes content but not the offsets digest
  let b = @protocol.Record::{
    timestamp: 2L,
    key: b"k",
    value: b"v",
    headers: [],
  }
  let (c4, o4) = @protocol.survivor_digest_step(c1, o1, 5L, b)
  assert_eq(o4, o2)
  assert_true(c4 != c2)
  // a different offset changes both digests
  let (c5, o5) = @protocol.survivor_digest_step(c1, o1, 6L, a)
  assert_true(c5 != c2 && o5 != o2)
}
