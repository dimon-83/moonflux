// SPDX-License-Identifier: Apache-2.0
// White-box tests for the C2 transaction coordinator, its durable state document
// and the shared request/validation codec. The wire-level end-to-end proof
// (serve, SC, data node, crash windows) lives in the e2e gate; what is pinned
// here is the decision algebra: persistence before decision, timeout abort,
// idempotent repeats, epoch fencing, corrupt-state refusal and marker/data
// validation.

///|
fn txn_dir(tag : String) -> String {
  let dir = "/tmp/moonflux_txn_fixture_\{tag}"
  let _ = @fs.remove_dir_all(dir)
  let _ = @fs.mkdirs(dir)
  dir
}

///|
fn txn_ok_fence() -> Result[Unit, String] {
  Ok(())
}

///|
fn txn_new_producer(dir : String) -> (Int64, Int32) {
  match allocate_producer_identity(dir, -1L, txn_ok_fence) {
    Ok(allocation) => (allocation.producer_id, allocation.producer_epoch)
    Err(e) => abort("allocate producer: \{e}")
  }
}

///|
test "txn coordinator: begin/add/commit are durable and idempotent" {
  let dir = txn_dir("happy")
  let (pid, epoch) = txn_new_producer(dir)
  let open = match txn_begin(dir, pid, epoch, 60000L, 1000L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("begin failed: \{e}")
  }
  assert_eq(open.state, "open")
  assert_eq(open.txn_id, "1")
  assert_eq(open.partitions.length(), 0)
  // no participants: commit refuses by name before persisting a decision
  match txn_commit(dir, "1", pid, epoch, 1001L, txn_ok_fence) {
    Err(TxnBad(msg)) => assert_true(msg.contains("no participant partitions"))
    _ => abort("commit without participants was accepted")
  }
  let p1 = TxnPartition::{ topic: "t", partition: 0, }
  let p2 = TxnPartition::{ topic: "t", partition: 1, }
  let added = match
    txn_add_partitions(dir, "1", pid, epoch, [p1, p2], 1002L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("add failed: \{e}")
  }
  assert_eq(added.partitions.length(), 2)
  // adding the same pair again is idempotent
  let again = match
    txn_add_partitions(dir, "1", pid, epoch, [p1], 1003L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("duplicate add failed: \{e}")
  }
  assert_eq(again.partitions.length(), 2)
  let committed = match txn_commit(dir, "1", pid, epoch, 1004L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("commit failed: \{e}")
  }
  assert_eq(committed.state, "committed")
  assert_eq(committed.reason, "")
  // repeated commit returns the same durable decision
  let repeat = match txn_commit(dir, "1", pid, epoch, 1005L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("repeat commit failed: \{e}")
  }
  assert_eq(repeat.state, "committed")
  assert_eq(repeat.updated_ms, 1004L)
  // abort after commit is refused
  match txn_abort(dir, "1", pid, epoch, 1006L, txn_ok_fence) {
    Err(TxnSequence(msg)) => assert_true(msg.contains("committed"))
    _ => abort("abort after commit was accepted")
  }
  // status after reopening the state document still sees the decision
  let status = match txn_status(dir, "1", 1007L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("status failed: \{e}")
  }
  assert_eq(status.state, "committed")
  assert_eq(status.partitions.length(), 2)
  // a second transaction gets a fresh id
  let second = match txn_begin(dir, pid, epoch, 0L, 1008L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("second begin failed: \{e}")
  }
  assert_eq(second.txn_id, "2")
  assert_eq(second.timeout_ms, TXN_DEFAULT_TIMEOUT_MS)
}

///|
test "txn coordinator: timeout abort, idempotent abort, and commit refusal" {
  let dir = txn_dir("timeout")
  let (pid, epoch) = txn_new_producer(dir)
  let record = match txn_begin(dir, pid, epoch, 50L, 1000L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("begin: \{e}")
  }
  assert_eq(record.timeout_ms, 50L)
  // before the deadline it is still open
  let still = match txn_status(dir, "1", 1040L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("status: \{e}")
  }
  assert_eq(still.state, "open")
  // observing after the deadline persists an aborted/timeout decision
  let expired = match txn_status(dir, "1", 1060L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("status after deadline: \{e}")
  }
  assert_eq(expired.state, "aborted")
  assert_eq(expired.reason, "timeout")
  // commit of a timed-out transaction is refused
  match txn_commit(dir, "1", pid, epoch, 1061L, txn_ok_fence) {
    Err(TxnSequence(msg)) => assert_true(msg.contains("timeout"))
    _ => abort("commit of a timed-out transaction was accepted")
  }
  // abort is idempotent and reports the same timeout reason
  let aborted = match txn_abort(dir, "1", pid, epoch, 1062L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("abort: \{e}")
  }
  assert_eq(aborted.state, "aborted")
  assert_eq(aborted.reason, "timeout")
  // timeout_ms bounds are checked before any state is written
  match txn_begin(dir, pid, epoch, -1L, 2000L, txn_ok_fence) {
    Err(TxnBad(msg)) => assert_true(msg.contains("timeout_ms"))
    _ => abort("negative timeout was accepted")
  }
  match
    txn_begin(dir, pid, epoch, TXN_MAX_TIMEOUT_MS + 1L, 2000L, txn_ok_fence) {
    Err(TxnBad(msg)) => assert_true(msg.contains("timeout_ms"))
    _ => abort("oversize timeout was accepted")
  }
}

///|
test "txn coordinator: old producer epoch cannot begin, decide or abort" {
  let dir = txn_dir("epoch")
  let (pid, epoch) = txn_new_producer(dir)
  let _ = match txn_begin(dir, pid, epoch, 0L, 1000L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("begin: \{e}")
  }
  let _ = match
    txn_add_partitions(
      dir,
      "1",
      pid,
      epoch,
      [TxnPartition::{ topic: "t", partition: 0, }],
      1001L,
      txn_ok_fence,
    ) {
    Ok(record) => record
    Err(e) => abort("add: \{e}")
  }
  // re-initializing bumps the epoch: the old epoch is fenced immediately
  let bumped = match allocate_producer_identity(dir, pid, txn_ok_fence) {
    Ok(allocation) => allocation
    Err(e) => abort("bump epoch: \{e}")
  }
  assert_eq(bumped.producer_epoch, epoch + 1)
  match txn_commit(dir, "1", pid, epoch, 1002L, txn_ok_fence) {
    Err(TxnSequence(msg)) => assert_true(msg.contains("fenced"))
    _ => abort("old epoch committed a transaction")
  }
  match txn_abort(dir, "1", pid, epoch, 1003L, txn_ok_fence) {
    Err(TxnSequence(msg)) => assert_true(msg.contains("fenced"))
    _ => abort("old epoch aborted a transaction")
  }
  match txn_begin(dir, pid, epoch, 0L, 1004L, txn_ok_fence) {
    Err(TxnSequence(msg)) => assert_true(msg.contains("fenced"))
    _ => abort("old epoch began a transaction")
  }
  // the new epoch cannot adopt a transaction begun under the old epoch:
  // re-initialization fences it, and only the timeout sweep retires it
  match txn_commit(dir, "1", pid, bumped.producer_epoch, 1005L, txn_ok_fence) {
    Err(TxnSequence(msg)) =>
      assert_true(msg.contains("belongs to producer epoch"))
    _ => abort("new epoch committed an old-epoch transaction")
  }
  match txn_commit(dir, "1", pid, epoch, 1005L, txn_ok_fence) {
    Err(TxnSequence(msg)) => assert_true(msg.contains("fenced"))
    _ => abort("old epoch committed after re-initialization")
  }
  // the deadline is still the only retirement path for the fenced open txn
  let retired = match txn_status(dir, "1", 61000L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("status after timeout: \{e}")
  }
  assert_eq(retired.state, "aborted")
  assert_eq(retired.reason, "timeout")
  // a transaction begun under a never-issued epoch is refused
  match txn_begin(dir, pid, epoch + 10, 0L, 1006L, txn_ok_fence) {
    Err(TxnSequence(msg)) => assert_true(msg.contains("never issued"))
    _ => abort("never-issued epoch began a transaction")
  }
  // an unknown producer cannot begin
  match txn_begin(dir, 999L, 0, 0L, 1007L, txn_ok_fence) {
    Err(TxnBad(msg)) => assert_true(msg.contains("unknown producer_id"))
    _ => abort("unknown producer began a transaction")
  }
}

///|
test "txn coordinator: corrupt state is refused, never silently reset" {
  let dir = txn_dir("corrupt")
  let _ = @fs.write_file("\{dir}/transactions.json", @utf8.encode("{not json"))
  match txn_status(dir, "1", 1L, txn_ok_fence) {
    Err(TxnStorage(msg)) => assert_true(msg.contains("transactions.json"))
    _ => abort("corrupt transactions.json was accepted")
  }
  // duplicate txn ids are corrupt
  let dup = "{\"next_id\":3,\"transactions\":[{\"txn_id\":\"1\",\"producer_id\":1,\"producer_epoch\":0,\"txn_epoch\":0,\"state\":\"open\",\"timeout_ms\":1000,\"created_ms\":1,\"updated_ms\":1,\"reason\":\"\",\"partitions\":[]},{\"txn_id\":\"1\",\"producer_id\":1,\"producer_epoch\":0,\"txn_epoch\":0,\"state\":\"open\",\"timeout_ms\":1000,\"created_ms\":1,\"updated_ms\":1,\"reason\":\"\",\"partitions\":[]}]}"
  let _ = @fs.write_file(
    "\{dir}/transactions.json",
    @utf8.encode(dup[0:dup.length()]),
  )
  match txn_status(dir, "1", 1L, txn_ok_fence) {
    Err(TxnStorage(msg)) => assert_true(msg.contains("duplicate txn_id"))
    _ => abort("duplicate txn ids were accepted")
  }
  // next_id that would reuse an existing id is corrupt
  let reuse = "{\"next_id\":1,\"transactions\":[{\"txn_id\":\"1\",\"producer_id\":1,\"producer_epoch\":0,\"txn_epoch\":0,\"state\":\"committed\",\"timeout_ms\":1000,\"created_ms\":1,\"updated_ms\":1,\"reason\":\"\",\"partitions\":[]}]}"
  let _ = @fs.write_file(
    "\{dir}/transactions.json",
    @utf8.encode(reuse[0:reuse.length()]),
  )
  match txn_status(dir, "1", 1L, txn_ok_fence) {
    Err(TxnStorage(msg)) => assert_true(msg.contains("reuse"))
    _ => abort("next_id reuse was accepted")
  }
  // an invalid state/reason pair is corrupt
  let badstate = "{\"next_id\":2,\"transactions\":[{\"txn_id\":\"1\",\"producer_id\":1,\"producer_epoch\":0,\"txn_epoch\":0,\"state\":\"open\",\"timeout_ms\":1000,\"created_ms\":1,\"updated_ms\":1,\"reason\":\"timeout\",\"partitions\":[]}]}"
  let _ = @fs.write_file(
    "\{dir}/transactions.json",
    @utf8.encode(badstate[0:badstate.length()]),
  )
  match txn_status(dir, "1", 1L, txn_ok_fence) {
    Err(TxnStorage(msg)) => assert_true(msg.contains("state/reason"))
    _ => abort("invalid state/reason was accepted")
  }
  // an unknown field in a record is corrupt
  let unknown = "{\"next_id\":2,\"transactions\":[{\"txn_id\":\"1\",\"producer_id\":1,\"producer_epoch\":0,\"txn_epoch\":0,\"state\":\"open\",\"timeout_ms\":1000,\"created_ms\":1,\"updated_ms\":1,\"reason\":\"\",\"partitions\":[],\"extra\":1}]}"
  let _ = @fs.write_file(
    "\{dir}/transactions.json",
    @utf8.encode(unknown[0:unknown.length()]),
  )
  match txn_status(dir, "1", 1L, txn_ok_fence) {
    Err(TxnStorage(msg)) => assert_true(msg.contains("unknown field"))
    _ => abort("unknown record field was accepted")
  }
}

///|
test "txn coordinator: a failed fence write publishes nothing" {
  let dir = txn_dir("fence")
  let (pid, epoch) = txn_new_producer(dir)
  match
    txn_begin(dir, pid, epoch, 0L, 1000L, fn() {
      Err("standby: not the active coordinator")
    }) {
    Err(TxnStorage(msg)) => assert_true(msg.contains("standby"))
    _ => abort("a fenced begin was accepted")
  }
  // no state document was published by the fenced begin
  assert_true(!@fs.exists("\{dir}/transactions.json").unwrap_or(false))
}

///|
test "txn wire: strict request parsing and marker/data validation" {
  // unknown fields and wrong types are refused
  let begin = parse_txn_begin_request(
    b"{\"producer_id\":1,\"producer_epoch\":0}",
  )
  match begin {
    Ok((pid, epoch, timeout)) => {
      assert_eq(pid, 1L)
      assert_eq(epoch, 0)
      assert_eq(timeout, 0L)
    }
    Err(_) => abort("valid begin request was refused")
  }
  match
    parse_txn_begin_request(
      b"{\"producer_id\":1,\"producer_epoch\":0,\"extra\":1}",
    ) {
    Err((code, msg)) => {
      assert_eq(code, @client.ERR_BAD_PAYLOAD)
      assert_true(msg.contains("unknown field"))
    }
    _ => abort("unknown begin field was accepted")
  }
  match
    parse_txn_begin_request(b"{\"producer_id\":\"1\",\"producer_epoch\":0}") {
    Err((code, _)) => assert_eq(code, @client.ERR_BAD_PAYLOAD)
    _ => abort("string producer_id was accepted")
  }
  match
    parse_txn_marker_request(
      b"{\"topic\":\"t\",\"partition\":0,\"txn_id\":\"1\",\"kind\":\"commit\"}",
    ) {
    Ok((topic, partition, txn_id, commit)) => {
      assert_eq(topic, "t")
      assert_eq(partition, 0)
      assert_eq(txn_id, "1")
      assert_true(commit)
    }
    Err(_) => abort("valid marker request was refused")
  }
  match
    parse_txn_marker_request(
      b"{\"topic\":\"t\",\"partition\":0,\"txn_id\":\"1\",\"kind\":\"maybe\"}",
    ) {
    Err((code, msg)) => {
      assert_eq(code, @client.ERR_BAD_PAYLOAD)
      assert_true(msg.contains("commit"))
    }
    _ => abort("unknown marker kind was accepted")
  }
  // an open transaction accepts data on a participant and refuses it elsewhere
  let open = TxnRecord::{
    txn_id: "1",
    producer_id: 7L,
    producer_epoch: 2,
    txn_epoch: 0,
    state: "open",
    timeout_ms: 1000L,
    created_ms: 1L,
    updated_ms: 1L,
    reason: "",
    partitions: [TxnPartition::{ topic: "t", partition: 0, }],
  }
  assert_true(txn_validate_data(open, "1", 7L, 2, "t", 0) is Ok(_))
  match txn_validate_data(open, "1", 7L, 2, "t", 1) {
    Err((code, msg)) => {
      assert_eq(code, @client.ERR_BAD_PAYLOAD)
      assert_true(msg.contains("AddPartitions"))
    }
    _ => abort("data on an unregistered partition was accepted")
  }
  match txn_validate_data(open, "1", 8L, 2, "t", 0) {
    Err((code, _)) => assert_eq(code, @client.ERR_BAD_PAYLOAD)
    _ => abort("data from another producer was accepted")
  }
  match txn_validate_data(open, "1", 7L, 1, "t", 0) {
    Err((code, _)) => assert_eq(code, @client.ERR_SEQUENCE)
    _ => abort("data from another epoch was accepted")
  }
  // no marker for an open transaction; committed accepts only commit markers
  match txn_validate_marker(open, "1", "t", 0, true) {
    Err((code, msg)) => {
      assert_eq(code, @client.ERR_SEQUENCE)
      assert_true(msg.contains("open"))
    }
    _ => abort("marker for an open transaction was accepted")
  }
  let committed = TxnRecord::{
    txn_id: "1",
    producer_id: 7L,
    producer_epoch: 2,
    txn_epoch: 0,
    state: "committed",
    timeout_ms: 1000L,
    created_ms: 1L,
    updated_ms: 2L,
    reason: "",
    partitions: [TxnPartition::{ topic: "t", partition: 0, }],
  }
  assert_true(txn_validate_marker(committed, "1", "t", 0, true) is Ok(_))
  match txn_validate_marker(committed, "1", "t", 0, false) {
    Err((code, msg)) => {
      assert_eq(code, @client.ERR_SEQUENCE)
      assert_true(msg.contains("abort marker refused"))
    }
    _ => abort("abort marker on a committed transaction was accepted")
  }
  match txn_validate_marker(committed, "1", "t", 1, true) {
    Err((code, msg)) => {
      assert_eq(code, @client.ERR_BAD_PAYLOAD)
      assert_true(msg.contains("participant"))
    }
    _ => abort("marker on an unregistered partition was accepted")
  }
  match txn_validate_data(committed, "1", 7L, 2, "t", 0) {
    Err((code, msg)) => {
      assert_eq(code, @client.ERR_SEQUENCE)
      assert_true(msg.contains("committed"))
    }
    _ => abort("data after commit was accepted")
  }
  // txn_id bytes: valid UTF-8 only, bounded
  assert_true(txn_id_from_bytes(b"42") is Ok("42"))
  match txn_id_from_bytes(b"") {
    Err((code, _)) => assert_eq(code, @client.ERR_BAD_PAYLOAD)
    _ => abort("empty txn_id was accepted")
  }
  match txn_id_from_bytes(b"\xff\xfe") {
    Err((code, _)) => assert_eq(code, @client.ERR_BAD_PAYLOAD)
    _ => abort("invalid UTF-8 txn_id was accepted")
  }
}
