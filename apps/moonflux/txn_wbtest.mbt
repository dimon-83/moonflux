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
    Ok(req) => {
      assert_eq(req.producer_id, 1L)
      assert_eq(req.producer_epoch, 0)
      assert_eq(req.timeout_ms, 0L)
      assert_eq(req.owner, "")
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
    owner: "",
    group: "",
    offsets: [],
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
    owner: "",
    group: "",
    offsets: [],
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

///|
test "txn coordinator C4: owner, group offsets, list and committed-offset lookup" {
  let dir = txn_dir("c4-offsets")
  let (pid, epoch) = txn_new_producer(dir)
  // owner is durable on the record; the C2 wrapper keeps it empty
  let owned = match
    txn_begin_owned(
      dir, pid, epoch, 60000L, "pipeline:alpha", 1000L, txn_ok_fence,
    ) {
    Ok(record) => record
    Err(e) => abort("owned begin failed: \{e}")
  }
  assert_eq(owned.owner, "pipeline:alpha")
  assert_eq(owned.group, "")
  assert_eq(owned.offsets.length(), 0)
  let plain = match txn_begin(dir, pid, epoch, 60000L, 1001L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("plain begin failed: \{e}")
  }
  assert_eq(plain.owner, "")

  // An only-offsets transaction (no participant partitions) is allowed, and
  // its offsets are durable on the committed record.
  let offsets_only = [
    TxnOffset::{ group: "g1", topic: "src", partition: 0, offset: 5L, },
  ]
  let ok = match
    txn_commit_with_offsets(
      dir, "2", pid, epoch, "g1", offsets_only, 1002L, txn_ok_fence,
    ) {
    Ok(record) => record
    Err(e) => abort("only-offsets commit failed: \{e}")
  }
  assert_eq(ok.state, "committed")
  assert_eq(ok.group, "g1")
  assert_eq(ok.offsets.length(), 1)
  assert_eq(ok.offsets[0].offset, 5L)

  // The open transaction with owner alpha commits its own group offsets.
  let p = TxnPartition::{ topic: "out", partition: 0, }
  let _ = match
    txn_add_partitions(dir, "1", pid, epoch, [p], 1003L, txn_ok_fence) {
    Ok(record) => record
    Err(e) => abort("add failed: \{e}")
  }
  // validation: offsets need a group; the group must own every offset;
  // duplicate partitions and backwards moves are refused before deciding
  match
    txn_commit_with_offsets(
      dir, "1", pid, epoch, "", offsets_only, 1004L, txn_ok_fence,
    ) {
    Err(TxnBad(msg)) => assert_true(msg.contains("must name its group"))
    _ => abort("offsets without a group were accepted")
  }
  match
    txn_commit_with_offsets(
      dir, "1", pid, epoch, "g2", offsets_only, 1005L, txn_ok_fence,
    ) {
    Err(TxnBad(msg)) => assert_true(msg.contains("belongs to group"))
    _ => abort("offsets of another group were accepted")
  }
  let duplicate = [
    TxnOffset::{ group: "g1", topic: "src", partition: 0, offset: 6L, },
    TxnOffset::{ group: "g1", topic: "src", partition: 0, offset: 7L, },
  ]
  match
    txn_commit_with_offsets(
      dir, "1", pid, epoch, "g1", duplicate, 1006L, txn_ok_fence,
    ) {
    Err(TxnBad(msg)) => assert_true(msg.contains("duplicate committed offsets"))
    _ => abort("duplicate committed offsets were accepted")
  }
  let backwards = [
    TxnOffset::{ group: "g1", topic: "src", partition: 0, offset: 4L, },
  ]
  match
    txn_commit_with_offsets(
      dir, "1", pid, epoch, "g1", backwards, 1007L, txn_ok_fence,
    ) {
    Err(TxnSequence(msg)) => assert_true(msg.contains("would go backwards"))
    _ => abort("a backwards group offset was accepted")
  }
  let ahead = [
    TxnOffset::{ group: "g1", topic: "aaa", partition: 0, offset: 3L, },
    TxnOffset::{ group: "g1", topic: "zzz", partition: 0, offset: 8L, },
  ]
  let committed = match
    txn_commit_with_offsets(
      dir, "1", pid, epoch, "g1", ahead, 1008L, txn_ok_fence,
    ) {
    Ok(record) => record
    Err(e) => abort("group commit failed: \{e}")
  }
  assert_eq(committed.state, "committed")
  assert_eq(committed.group, "g1")
  assert_eq(committed.offsets.length(), 2)
  // idempotent repeat with the same offsets; different offsets/group are refused
  let repeat = match
    txn_commit_with_offsets(
      dir, "1", pid, epoch, "g1", ahead, 1009L, txn_ok_fence,
    ) {
    Ok(record) => record
    Err(e) => abort("idempotent group commit failed: \{e}")
  }
  assert_eq(repeat.updated_ms, 1008L)
  match
    txn_commit_with_offsets(
      dir,
      "1",
      pid,
      epoch,
      "g1",
      [TxnOffset::{ group: "g1", topic: "aaa", partition: 0, offset: 9L, }],
      1010L,
      txn_ok_fence,
    ) {
    Err(TxnSequence(msg)) => assert_true(msg.contains("different offsets"))
    _ => abort("a committed transaction accepted different offsets")
  }
  match
    txn_commit_with_offsets(dir, "1", pid, epoch, "g2", [], 1011L, txn_ok_fence) {
    Err(TxnSequence(msg)) =>
      assert_true(msg.contains("already committed for group"))
    _ => abort("a committed transaction accepted a different group")
  }

  // list: owner filter, state filter, and the committed-offset lookup
  let mine = match
    txn_list_owned(dir, "pipeline:alpha", "all", 1012L, txn_ok_fence) {
    Ok(records) => records
    Err(e) => abort("list failed: \{e}")
  }
  assert_eq(mine.length(), 1)
  assert_eq(mine[0].txn_id, "1")
  let committed_list = match
    txn_list_owned(dir, "pipeline:alpha", "committed", 1013L, txn_ok_fence) {
    Ok(records) => records
    Err(e) => abort("committed list failed: \{e}")
  }
  assert_eq(committed_list.length(), 1)
  let open_list = match
    txn_list_owned(dir, "pipeline:alpha", "open", 1014L, txn_ok_fence) {
    Ok(records) => records
    Err(e) => abort("open list failed: \{e}")
  }
  assert_eq(open_list.length(), 0)
  let beta = match
    txn_list_owned(dir, "pipeline:beta", "all", 1015L, txn_ok_fence) {
    Ok(records) => records
    Err(e) => abort("beta list failed: \{e}")
  }
  assert_eq(beta.length(), 0)
  let all = match txn_list_owned(dir, "", "all", 1016L, txn_ok_fence) {
    Ok(records) => records
    Err(e) => abort("all list failed: \{e}")
  }
  assert_eq(all.length(), 2)
  match txn_list_owned(dir, "", "bogus", 1017L, txn_ok_fence) {
    Err(TxnBad(msg)) => assert_true(msg.contains("state filter"))
    _ => abort("an unknown state filter was accepted")
  }
  // the highest committed offset per (topic, partition), deterministic order
  let group_offsets = match
    txn_offsets_for_group(dir, "g1", 1018L, txn_ok_fence) {
    Ok(offsets) => offsets
    Err(e) => abort("offset lookup failed: \{e}")
  }
  assert_eq(group_offsets.length(), 3)
  assert_eq(group_offsets[0].topic, "aaa")
  assert_eq(group_offsets[0].offset, 3L)
  assert_eq(group_offsets[1].topic, "src")
  assert_eq(group_offsets[1].offset, 5L)
  assert_eq(group_offsets[2].topic, "zzz")
  assert_eq(group_offsets[2].offset, 8L)
  let none = match txn_offsets_for_group(dir, "none", 1019L, txn_ok_fence) {
    Ok(offsets) => offsets
    Err(e) => abort("unknown-group lookup failed: \{e}")
  }
  assert_eq(none.length(), 0)
}

///|
test "C4 group fence: generation, membership and assignment gate a commit" {
  let (registry, store) = group_fixture("c4-fence", "events")
  let view = match
    registry.join(join_req("g", "m1", ["events"]), store, 1000L) {
    Ok(view) => view
    Err(e) => abort("join: \{e}")
  }
  let epoch1 = view.epoch
  let events0 = [
    TxnOffset::{ group: "g", topic: "events", partition: 0, offset: 5L, },
  ]
  assert_true(
    registry.check_txn_commit_fence(store, "g", "m1", epoch1, events0) is Ok(_),
  )
  // stale generation (a rebalance moved the group)
  match
    registry.check_txn_commit_fence(store, "g", "m1", epoch1 - 1L, events0) {
    Err(e) => assert_true(e.contains("generation"))
    Ok(_) => abort("a stale generation passed the transactional fence")
  }
  // a member the coordinator does not know
  match registry.check_txn_commit_fence(store, "g", "ghost", epoch1, events0) {
    Err(e) => assert_true(e.contains("not in group"))
    Ok(_) => abort("an unknown member passed the transactional fence")
  }
  // a group that does not exist
  match registry.check_txn_commit_fence(store, "nope", "m1", epoch1, events0) {
    Err(e) => assert_true(e.contains("no such group"))
    Ok(_) => abort("an unknown group passed the transactional fence")
  }
  // the second member owns events[1]; events[0] is m1's, so m2's offset
  // on partition 0 is refused even at the current generation
  let view2 = match
    registry.join(join_req("g", "m2", ["events"]), store, 1100L) {
    Ok(view) => view
    Err(e) => abort("second join: \{e}")
  }
  let epoch2 = view2.epoch
  let events1 = [
    TxnOffset::{ group: "g", topic: "events", partition: 1, offset: 3L, },
  ]
  assert_true(
    registry.check_txn_commit_fence(store, "g", "m2", epoch2, events1) is Ok(_),
  )
  match registry.check_txn_commit_fence(store, "g", "m2", epoch2, events0) {
    Err(e) => assert_true(e.contains("does not hold events[0]"))
    Ok(_) => abort("m2 committed an offset on a partition it does not hold")
  }
  // a mixed offsets array is refused as a whole: one unheld partition fails it
  match
    registry.check_txn_commit_fence(store, "g", "m2", epoch2, [
      TxnOffset::{ group: "g", topic: "events", partition: 1, offset: 3L, },
      TxnOffset::{ group: "g", topic: "events", partition: 0, offset: 4L, },
    ]) {
    Err(e) => assert_true(e.contains("does not hold events[0]"))
    Ok(_) => abort("a mixed assignment passed the transactional fence")
  }
}

///|
test "C4: MCP semantics JSON agrees with the transactional plan text" {
  let spec = match
    @spec.parse_spec(
      "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}",
    ) {
    Ok(spec) => spec
    Err(errors) => abort("transactional spec rejected: \{errors}")
  }
  let json = pipeline_semantics_json(spec).stringify()
  assert_true(json.contains("\"delivery\":\"transactional\""))
  assert_true(json.contains("\"exactly_once\":\"supported\""))
  assert_true(json.contains("\"transactions\":\"supported\""))
  assert_true(json.contains("delivery=transactional"))
  let legacy = match
    @spec.parse_spec(
      "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"plain\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}",
    ) {
    Ok(spec) => spec
    Err(errors) => abort("legacy spec rejected: \{errors}")
  }
  let plain = pipeline_semantics_json(legacy).stringify()
  assert_true(plain.contains("\"delivery\":\"at-least-once\""))
  assert_true(plain.contains("\"exactly_once\":\"unsupported\""))
  assert_true(plain.contains("\"transactions\":\"unsupported\""))
  assert_true(plain.contains("delivery=at-least-once"))
}

///|
test "C5a: multi-sink and graph transactional plans declare the single transaction" {
  let linear = match
    @spec.parse_spec(
      "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sinks\":[{\"type\":\"topic\",\"name\":\"out-a\"},{\"type\":\"topic\",\"name\":\"out-b\"}],\"delivery\":{\"transactional\":true}}}",
    ) {
    Ok(spec) => spec
    Err(errors) => abort("multi-sink spec rejected: \{errors}")
  }
  assert_eq(
    pipeline_semantics_text(linear),
    "semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=2; outbox=off",
  )
  assert_eq(
    transactional_detail_line(linear),
    "transactional: opt-in; source=topic:src (resume progress in the state topic); sinks=topic:out-a,topic:out-b; state=topic:st (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/state/all sinks committed in one transaction",
  )
  // one sink keeps the C4 singular wording byte-identical
  let single = match
    @spec.parse_spec(
      "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}",
    ) {
    Ok(spec) => spec
    Err(errors) => abort("single-sink spec rejected: \{errors}")
  }
  assert_eq(
    transactional_detail_line(single),
    "transactional: opt-in; source=topic:src (resume progress in the state topic); sink=topic:out; state=topic:st (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/state/sink committed in one transaction",
  )
  let graph_text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"delivery\":{\"transactional\":true},\"graph\":{\"edge_routing\":\"all\",\"nodes\":[{\"id\":\"hi\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x >= 2\"}},{\"id\":\"sink-a\",\"kind\":\"sink\",\"sink\":{\"type\":\"topic\",\"name\":\"out-a\"}},{\"id\":\"sink-b\",\"kind\":\"sink\",\"sink\":{\"type\":\"topic\",\"name\":\"out-b\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"hi\",\"when\":\"payload.x >= 2\"},{\"from\":\"hi\",\"to\":\"sink-a\"},{\"from\":\"$source\",\"to\":\"sink-b\"}]}}}"
  let doc = match @pipeline.parse_graph_document(graph_text) {
    Ok(doc) => doc
    Err(errors) => abort("transactional graph rejected: \{errors}")
  }
  assert_eq(
    pipeline_semantics_text_graph(doc.pipeline, doc.graph),
    "semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=all; general_dag=supported; dag_atomicity=supported; extra_sources=0; sinks=2; outbox=off",
  )
  assert_eq(
    transactional_graph_detail_line(doc.pipeline, doc.graph),
    "transactional: opt-in; topology=general-dag; edge_routing=all; source=topic:src (resume progress in the state topic); sinks=topic:out-a,topic:out-b; state=topic:st (1 partition); engine=row; outcome visible only at the commit marker (read_committed); progress/branches/state/all sinks committed in one transaction",
  )
  let graph_json = pipeline_semantics_graph_json(doc.pipeline, doc.graph).stringify()
  assert_true(graph_json.contains("\"delivery\":\"transactional\""))
  assert_true(graph_json.contains("\"exactly_once\":\"supported\""))
  assert_true(graph_json.contains("\"transactions\":\"supported\""))
  assert_true(graph_json.contains("\"dag_atomicity\":\"supported\""))
  assert_true(graph_json.contains("\"sinks\":2"))
  assert_true(graph_json.contains("dag_atomicity=supported"))
  // a non-transactional graph keeps the at-least-once declaration
  let plain_text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-plain\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"topic\":{\"name\":\"t\"},\"graph\":{\"edge_routing\":\"all\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}}}"
  let plain_doc = match @pipeline.parse_graph_document(plain_text) {
    Ok(doc) => doc
    Err(errors) => abort("plain graph rejected: \{errors}")
  }
  let plain_json = pipeline_semantics_graph_json(
    plain_doc.pipeline,
    plain_doc.graph,
  ).stringify()
  assert_true(plain_json.contains("\"delivery\":\"at-least-once\""))
  assert_true(plain_json.contains("\"dag_atomicity\":\"unsupported\""))
  assert_true(plain_json.contains("\"transactions\":\"unsupported\""))
  // the linear MCP JSON counts every sink too
  let linear_json = pipeline_semantics_json(linear).stringify()
  assert_true(linear_json.contains("\"delivery\":\"transactional\""))
  assert_true(linear_json.contains("\"sinks\":2"))
}
