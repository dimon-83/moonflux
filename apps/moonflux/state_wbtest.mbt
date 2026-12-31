// SPDX-License-Identifier: Apache-2.0
// White-box tests for the state keyspace shard function.

///|
test "state shards are deterministic across processes and keys spread over partitions" {
  let keys = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"]
  let shards : Array[Int32] = []
  for key in keys {
    let bytes = @utf8.encode(key)
    let first = state_shard_of(bytes, 3)
    let second = state_shard_of(bytes, 3)
    assert_eq(first, second)
    assert_true(first >= 0)
    assert_true(first < 3)
    shards.push(first)
  }
  // all six keys are always assigned; at least two partitions receive one
  assert_eq(shards.length(), 6)
  let mut in_first = 0
  let mut in_second = 0
  let mut in_third = 0
  for shard in shards {
    if shard == 0 {
      in_first += 1
    } else if shard == 1 {
      in_second += 1
    } else {
      in_third += 1
    }
  }
  assert_true(in_first + in_second + in_third == 6)
  assert_true(
    (if in_first > 0 { 1 } else { 0 }) +
    (if in_second > 0 { 1 } else { 0 }) +
    (if in_third > 0 { 1 } else { 0 }) >=
    2,
  )
  // one partition is the old single-shard behaviour for every key
  for key in keys {
    assert_eq(state_shard_of(@utf8.encode(key), 1), 0)
  }
}

///|
test "prefixed operator state keys use the full physical key for routing" {
  let prefix = "__moonflux_op__/p157-shard/1/"
  assert_eq(state_shard_of(@utf8.encode(prefix + "alpha"), 3), 2)
  assert_eq(state_shard_of(@utf8.encode(prefix + "beta"), 3), 1)
  assert_eq(state_shard_of(@utf8.encode(prefix + "gamma"), 3), 0)
  assert_eq(state_shard_of(@utf8.encode(prefix + "one"), 3), 2)
}

///|
test "a sharded batch appends the metadata shard last" {
  let order = state_shard_append_order(3)
  let marker_shard = state_shard_of(@utf8.encode(STATE_PROGRESS_KEY), 3)
  assert_eq(order.length(), 3)
  assert_eq(order[2], marker_shard)
  for shard in order {
    assert_true(shard >= 0 && shard < 3)
  }
  assert_true(
    order[0] != order[1] && order[1] != order[2] && order[0] != order[2],
  )
  // every shard is visited exactly once even when a batch has no host state
  assert_eq(state_shard_append_order(3).length(), 3)
}

///|
test "host cursor, outbox and progress state share the metadata shard" {
  let metadata = state_shard_of(@utf8.encode(STATE_PROGRESS_KEY), 3)
  assert_eq(state_record_shard(@utf8.encode(STATE_PROGRESS_KEY), 3), metadata)
  for
    key in [
      "__moonflux_host__/source/p/side", "__moonflux_host__/join/p/0/bucket", "__moonflux_host__/outbox/p/seq",
      "__moonflux_host__/outbox/p/batch/7/0",
    ] {
    assert_eq(state_record_shard(@utf8.encode(key), 3), metadata)
  }
  // operator state is not pulled into the metadata shard
  let alpha = state_shard_of(
    @utf8.encode("__moonflux_op__/p157-shard/1/alpha"),
    3,
  )
  assert_eq(
    state_record_shard(@utf8.encode("__moonflux_op__/p157-shard/1/alpha"), 3),
    alpha,
  )
  // one partition keeps every key on partition 0
  assert_eq(state_record_shard(@utf8.encode(STATE_PROGRESS_KEY), 1), 0)
  assert_eq(state_record_shard(@utf8.encode("alpha"), 1), 0)
}
