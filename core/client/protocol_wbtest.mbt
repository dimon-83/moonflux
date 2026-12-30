///|
/// The run record's boundary: a run whose source has no offsets sends -1, and
/// the varints here are unsigned while the writer emits signed LEB128 — so -1
/// used to arrive as 127 (measured in the P37-2 listing: a file source "had
/// consumed offset 127"). Pin every shape of the field.
test "run record progress round-trips, including 'no offsets'" {
  for progress in [-1L, 0L, 1L, 127L, 1000000L, 1099511627776L] {
    let record = RunRecord::{
      id: "task@3#0",
      task: "task",
      revision: 3L,
      address: "host",
      pid: 4242,
      data_dir: "/tmp/d",
      progress,
      stopped: false,
      state: "",
    }
    match decode_run(encode_run(record)) {
      Ok(back) => {
        assert_eq(back.progress, progress)
        assert_eq(back.id, record.id)
        assert_eq(back.pid, 4242)
      }
      Err(e) => abort("decode failed: \{e}")
    }
  }
}

///|
/// The worker beat round-trips. The worker id's bounds are enforced on DECODE
/// (an empty or oversized id would make the scheduling table lie about who
/// asked), so both directions get a leg.
test "worker beat and placement round-trip" {
  let beat = WorkerBeat::{
    worker: "worker-a",
    address: "host-1",
    data_dir: "/tmp/d",
    max_tasks: 0,
  }
  match decode_worker_beat(encode_worker_beat(beat)) {
    Ok(back) => {
      assert_eq(back.worker, "worker-a")
      assert_eq(back.address, "host-1")
      assert_eq(back.data_dir, "/tmp/d")
    }
    Err(e) => abort("decode worker beat failed: \{e}")
  }
  for
    bad in [
      "", "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
    ] {
    let payload = encode_worker_beat(WorkerBeat::{
      worker: bad,
      address: "h",
      data_dir: "d",
      max_tasks: 0,
    })
    assert_true(decode_worker_beat(payload) is Err(_))
  }
  let placement = WorkerPlacement::{
    has_set: true,
    revision: 42L,
    tasks: ["relay-a", "relay-b"],
  }
  match decode_worker_placement(encode_worker_placement(placement)) {
    Ok(back) => {
      assert_eq(back.has_set, true)
      assert_eq(back.revision, 42L)
      assert_eq(back.tasks, ["relay-a", "relay-b"])
    }
    Err(e) => abort("decode placement failed: \{e}")
  }
  let none = WorkerPlacement::{ has_set: false, revision: 0L, tasks: [], }
  match decode_worker_placement(encode_worker_placement(none)) {
    Ok(back) => {
      assert_eq(back.has_set, false)
      assert_eq(back.tasks.length(), 0)
    }
    Err(e) => abort("decode empty placement failed: \{e}")
  }
}

///|
/// The scheduling table's rows round-trip, including a pending row whose
/// reason is the whole point of the table.
test "schedule rows round-trip" {
  let rows = [
    ScheduleRow::{
      task: "relay-a",
      target: "worker-a",
      owner: "worker-a",
      state: "running",
      reason: "",
    },
    ScheduleRow::{
      task: "relay-c",
      target: "worker-c",
      owner: "",
      state: "pending",
      reason: "target worker worker-c has no live runner (a pin is a declaration: not reassigned)",
    },
  ]
  match decode_schedule_rows(encode_schedule_rows(rows)) {
    Ok(back) => {
      assert_eq(back.length(), 2)
      assert_eq(back[0].state, "running")
      assert_eq(back[1].state, "pending")
      assert_eq(back[1].reason, rows[1].reason)
    }
    Err(e) => abort("decode schedule rows failed: \{e}")
  }
}

///|
/// The task-enabled flip: one field, one byte, and the byte is checked —
/// a truncated or garbage flag is a refusal, not a guess.
test "task enabled round-trip and byte bounds" {
  match decode_task_enabled(encode_task_enabled("relay-a", true)) {
    Ok((name, enabled)) => {
      assert_eq(name, "relay-a")
      assert_eq(enabled, true)
    }
    Err(e) => abort("decode task enabled failed: \{e}")
  }
  match decode_task_enabled(encode_task_enabled("relay-a", false)) {
    Ok((name, enabled)) => {
      assert_eq(name, "relay-a")
      assert_eq(enabled, false)
    }
    Err(e) => abort("decode task enabled(false) failed: \{e}")
  }
  assert_true(decode_task_enabled(encode_task_enabled("", true)) is Err(_))
  let truncated = @buffer.Buffer::Buffer()
  truncated.write_byte(b'\x02')
  assert_true(decode_task_enabled(truncated.to_bytes()) is Err(_))
}

///|
test "sync digest probe round-trips, and malformed shapes are refused" {
  let ref = PartitionRef::{ topic: "events", partition: 1, }
  let request = encode_sync_digest_request(ref, 10L, 42L)
  match decode_sync_digest_request(request) {
    Ok((got, first, offset)) => {
      assert_eq(got.topic, "events")
      assert_eq(got.partition, 1)
      assert_eq(first, 10L)
      assert_eq(offset, 42L)
    }
    Err(e) => abort("digest request did not decode: \{e}")
  }
  // ordered, non-negative offsets only
  assert_true(
    decode_sync_digest_request(encode_sync_digest_request(ref, 10L, 9L))
    is Err(_),
  )
  assert_true(
    decode_sync_digest_request(encode_sync_digest_request(ref, -1L, 0L))
    is Err(_),
  )
  // trailing bytes are a disagreement, not something to ignore
  let extended = @buffer.Buffer::Buffer()
  extended.write_bytes(request)
  extended.write_byte(b'\x00')
  assert_true(decode_sync_digest_request(extended.to_bytes()) is Err(_))

  let available = encode_sync_digest_response(SyncDigestResponse::{
    available: true,
    digest: 0xDEADBEEFU,
  })
  match decode_sync_digest_response(available) {
    Ok(response) => {
      assert_true(response.available)
      assert_eq(response.digest, 0xDEADBEEFU)
    }
    Err(e) => abort("available digest response did not decode: \{e}")
  }
  let unavailable = encode_sync_digest_response(SyncDigestResponse::{
    available: false,
    digest: 0U,
  })
  match decode_sync_digest_response(unavailable) {
    Ok(response) => assert_true(not(response.available))
    Err(e) => abort("unavailable digest response did not decode: \{e}")
  }
  assert_true(decode_sync_digest_response(b"") is Err(_))
  assert_true(decode_sync_digest_response(b"\x01\x00") is Err(_))
  assert_true(decode_sync_digest_response(b"\x02") is Err(_))
}

///|
test "worker capacity is an optional beat tail" {
  let beat = WorkerBeat::{
    worker: "worker-a",
    address: "host-1",
    data_dir: "/tmp/d",
    max_tasks: 2,
  }
  match decode_worker_beat(encode_worker_beat(beat)) {
    Ok(back) => {
      assert_eq(back.max_tasks, 2)
      assert_eq(back.worker, "worker-a")
    }
    Err(e) => abort("decode worker beat with capacity: \{e}")
  }
  // an old beat (no trailing capacity) still decodes, as unlimited (0)
  let old = WorkerBeat::{
    worker: "worker-a",
    address: "host-1",
    data_dir: "/tmp/d",
    max_tasks: 0,
  }
  match decode_worker_beat(encode_worker_beat(old)) {
    Ok(back) => assert_eq(back.max_tasks, 0)
    Err(e) => abort("decode old worker beat: \{e}")
  }
}

///|
test "automatic balance requests and replies round-trip with strict bounds" {
  let start = BalanceRequest::{
    op: BALANCE_START,
    topic: "events",
    max_moves: 8,
  }
  match decode_balance_request(encode_balance_request(start)) {
    Ok(back) => {
      assert_eq(back.op, BALANCE_START)
      assert_eq(back.topic, "events")
      assert_eq(back.max_moves, 8)
    }
    Err(e) => abort("balance request did not decode: \{e}")
  }
  // status/cancel carry max_moves 0; an empty topic means every topic
  let status = BalanceRequest::{ op: BALANCE_STATUS, topic: "", max_moves: 0, }
  match decode_balance_request(encode_balance_request(status)) {
    Ok(back) => {
      assert_eq(back.op, BALANCE_STATUS)
      assert_eq(back.max_moves, 0)
    }
    Err(e) => abort("balance status did not decode: \{e}")
  }
  // plan/start need at least one move to consider
  let zero = BalanceRequest::{ op: BALANCE_PLAN, topic: "", max_moves: 0, }
  assert_true(decode_balance_request(encode_balance_request(zero)) is Err(_))
  let too_many = BalanceRequest::{
    op: BALANCE_START,
    topic: "",
    max_moves: 1025,
  }
  assert_true(
    decode_balance_request(encode_balance_request(too_many)) is Err(_),
  )
  // unknown op and trailing bytes are refused
  let unknown = b"\x0C\x00\x01"
  assert_true(decode_balance_request(unknown) is Err(_))
  assert_true(decode_balance_request(b"\x01\x00\x01\xFF") is Err(_))
  assert_true(decode_balance_request(b"") is Err(_))

  let reply = BalanceReply::{
    started: 2,
    pending: 5,
    plan: "events[0] 127.0.0.1:2 -> 127.0.0.1:3\nevents[1] 127.0.0.1:1 -> 127.0.0.1:4",
  }
  match decode_balance_reply(encode_balance_reply(reply)) {
    Ok(back) => {
      assert_eq(back.started, 2)
      assert_eq(back.pending, 5)
      assert_eq(back.plan, reply.plan)
    }
    Err(e) => abort("balance reply did not decode: \{e}")
  }
  assert_true(decode_balance_reply(b"") is Err(_))
  assert_true(decode_balance_reply(b"\x01\x02\x00\xFF") is Err(_))
}

///|
test "node retire requests and statuses round-trip with strict shapes" {
  let start = encode_node_retire_request("127.0.0.1:9002", NODE_RETIRE_START)
  match decode_node_retire_request(start) {
    Ok((address, op)) => {
      assert_eq(address, "127.0.0.1:9002")
      assert_eq(op, NODE_RETIRE_START)
    }
    Err(e) => abort("retire start request did not decode: \{e}")
  }
  let cancel = encode_node_retire_request("127.0.0.1:9002", NODE_RETIRE_CANCEL)
  match decode_node_retire_request(cancel) {
    Ok((_, op)) => assert_eq(op, NODE_RETIRE_CANCEL)
    Err(e) => abort("retire cancel request did not decode: \{e}")
  }
  let empty = encode_node_retire_request("", NODE_RETIRE_START)
  assert_true(decode_node_retire_request(empty) is Err(_))
  let bad_op = b"\x03host\x09"
  assert_true(decode_node_retire_request(bad_op) is Err(_))
  let trailing = b"\x01host\x01\xFF"
  assert_true(decode_node_retire_request(trailing) is Err(_))
  assert_true(decode_node_retire_request(b"") is Err(_))

  let status = NodeRetireStatus::{
    active: true,
    retired: false,
    replicas: 4,
    led: 2,
    pending: 3,
  }
  match decode_node_retire_status(encode_node_retire_status(status)) {
    Ok(back) => {
      assert_true(back.active)
      assert_true(!back.retired)
      assert_eq(back.replicas, 4)
      assert_eq(back.led, 2)
      assert_eq(back.pending, 3)
    }
    Err(e) => abort("retire status did not decode: \{e}")
  }
  let done = NodeRetireStatus::{
    active: false,
    retired: true,
    replicas: 0,
    led: 0,
    pending: 0,
  }
  match decode_node_retire_status(encode_node_retire_status(done)) {
    Ok(back) => {
      assert_true(!back.active)
      assert_true(back.retired)
    }
    Err(e) => abort("completed retire status did not decode: \{e}")
  }
  // flags must be 0 or 1, and no trailing bytes
  assert_true(decode_node_retire_status(b"\x02\x00\x00\x00\x00") is Err(_))
  assert_true(decode_node_retire_status(b"\x00\x02\x00\x00\x00") is Err(_))
  assert_true(decode_node_retire_status(b"\x00\x00\x00\x00\x00\xFF") is Err(_))
  assert_true(decode_node_retire_status(b"") is Err(_))
}

///|
test "leader move requests and statuses round-trip with strict shapes" {
  let start = MoveLeaderRequest::{
    op: LEADER_MOVE_START,
    topic: "events",
    partition: 2,
    target: "127.0.0.1:9002",
  }
  match decode_move_leader_request(encode_move_leader_request(start)) {
    Ok(back) => {
      assert_eq(back.op, LEADER_MOVE_START)
      assert_eq(back.topic, "events")
      assert_eq(back.partition, 2)
      assert_eq(back.target, "127.0.0.1:9002")
    }
    Err(e) => abort("leader move start did not decode: \{e}")
  }
  let status = MoveLeaderRequest::{
    op: LEADER_MOVE_STATUS,
    topic: "events",
    partition: 2,
    target: "",
  }
  match decode_move_leader_request(encode_move_leader_request(status)) {
    Ok(back) => {
      assert_eq(back.op, LEADER_MOVE_STATUS)
      assert_eq(back.target, "")
    }
    Err(e) => abort("leader move status did not decode: \{e}")
  }
  let missing = MoveLeaderRequest::{
    op: LEADER_MOVE_START,
    topic: "events",
    partition: 0,
    target: "",
  }
  assert_true(
    decode_move_leader_request(encode_move_leader_request(missing)) is Err(_),
  )
  let unknown = b"\x09\x00\x06events\x00\x00"
  assert_true(decode_move_leader_request(unknown) is Err(_))
  assert_true(decode_move_leader_request(b"") is Err(_))

  let reply = LeaderMoveStatus::{
    active: true,
    leader: "127.0.0.1:9001",
    target: "127.0.0.1:9002",
  }
  match decode_leader_move_status(encode_leader_move_status(reply)) {
    Ok(back) => {
      assert_true(back.active)
      assert_eq(back.leader, "127.0.0.1:9001")
      assert_eq(back.target, "127.0.0.1:9002")
    }
    Err(e) => abort("leader move status did not decode: \{e}")
  }
  let done = LeaderMoveStatus::{
    active: false,
    leader: "127.0.0.1:9002",
    target: "",
  }
  match decode_leader_move_status(encode_leader_move_status(done)) {
    Ok(back) => {
      assert_true(!back.active)
      assert_eq(back.leader, "127.0.0.1:9002")
    }
    Err(e) => abort("completed leader move status did not decode: \{e}")
  }
  assert_true(decode_leader_move_status(b"\x02\x00\x00") is Err(_))
  assert_true(decode_leader_move_status(b"\x00\x00\x00\xFF") is Err(_))
  assert_true(decode_leader_move_status(b"") is Err(_))
}

///|
test "leader balance operations use the balance request shape with separate op codes" {
  for op in [BALANCE_LEADER_PLAN, BALANCE_LEADER_START] {
    let request = BalanceRequest::{ op, topic: "events", max_moves: 3, }
    match decode_balance_request(encode_balance_request(request)) {
      Ok(back) => {
        assert_eq(back.op, op)
        assert_eq(back.topic, "events")
        assert_eq(back.max_moves, 3)
      }
      Err(e) => abort("leader balance request did not decode: \{e}")
    }
  }
  for op in [BALANCE_LEADER_STATUS, BALANCE_LEADER_CANCEL] {
    let request = BalanceRequest::{ op, topic: "", max_moves: 0, }
    match decode_balance_request(encode_balance_request(request)) {
      Ok(back) => assert_eq(back.op, op)
      Err(e) => abort("leader balance control request did not decode: \{e}")
    }
  }
  let zero = BalanceRequest::{
    op: BALANCE_LEADER_START,
    topic: "",
    max_moves: 0,
  }
  assert_true(decode_balance_request(encode_balance_request(zero)) is Err(_))
}

///|
test "repair balance operations use the balance request shape with separate op codes" {
  for op in [BALANCE_REPAIR_PLAN, BALANCE_REPAIR_START] {
    let request = BalanceRequest::{ op, topic: "events", max_moves: 2, }
    match decode_balance_request(encode_balance_request(request)) {
      Ok(back) => {
        assert_eq(back.op, op)
        assert_eq(back.topic, "events")
        assert_eq(back.max_moves, 2)
      }
      Err(e) => abort("repair balance request did not decode: \{e}")
    }
  }
  for op in [BALANCE_REPAIR_STATUS, BALANCE_REPAIR_CANCEL] {
    let request = BalanceRequest::{ op, topic: "", max_moves: 0, }
    match decode_balance_request(encode_balance_request(request)) {
      Ok(back) => assert_eq(back.op, op)
      Err(e) => abort("repair balance control request did not decode: \{e}")
    }
  }
  let zero = BalanceRequest::{
    op: BALANCE_REPAIR_START,
    topic: "",
    max_moves: 0,
  }
  assert_true(decode_balance_request(encode_balance_request(zero)) is Err(_))
}

///|
test "quorum ack query and reply round-trip with strict shapes" {
  let query = AckQuery::{ topic: "events", partition: 2, target: 314L, }
  match decode_ack_query(encode_ack_query(query)) {
    Ok(back) => {
      assert_eq(back.topic, query.topic)
      assert_eq(back.partition, query.partition)
      assert_eq(back.target, query.target)
    }
    Err(e) => abort("ack query decode failed: \{e}")
  }
  let info = AckInfo::{ leader_leo: 320L, acked: 2L, quorum: 2L, replicas: 3L, }
  match decode_ack_info(encode_ack_info(info)) {
    Ok(back) => {
      assert_eq(back.leader_leo, info.leader_leo)
      assert_eq(back.acked, info.acked)
      assert_eq(back.quorum, info.quorum)
      assert_eq(back.replicas, info.replicas)
    }
    Err(e) => abort("ack info decode failed: \{e}")
  }
  // truncated and negative-target queries are refused rather than guessed
  assert_true(decode_ack_info(b"") is Err(_))
  let negative = AckQuery::{ topic: "t", partition: 0, target: -1L, }
  assert_true(decode_ack_query(encode_ack_query(negative)) is Err(_))
}
