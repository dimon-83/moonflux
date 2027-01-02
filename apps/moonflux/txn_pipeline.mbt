// SPDX-License-Identifier: Apache-2.0
// C4/C5a: the transactional pipeline closed loop.
//
// Narrow shape only (validated by the spec parser and again at startup):
//   topic source (--resume, progress in the state topic) OR group source
//   -> row transforms, either a linear chain (fan-out to every sink) or a
//      single-lane spec.graph (branches/merges, row graph runtime)
//   -> one or more internal topic sinks,
//   with an optional single-partition state topic.
//
// One input batch is one transaction:
//   1. begin(txn_id) @ coordinator, AddPartitions(one entry per non-empty
//      sink partition, plus state[0] when state/progress is written)
//   2. write every sink's output records, then the state/progress records, as
//      MFB v2 DATA batches
//   3. commit (for a group source this carries the next offsets and the
//      member/generation fence; the coordinator decision is durable first)
//   4. write commit markers to every participant partition
// Only after its commit marker does read_committed expose a partition's
// records. The commit decision is one; recovery finishes any markers a crash
// left unwritten, so every participant ends up exposed together. A crash
// before the commit decision leaves an open transaction whose data is hidden;
// the next run lists its own owner's transactions, aborts open ones, and
// finishes markers for committed/aborted decisions. Group offsets are read
// from the coordinator's committed transactions (T1), never from groups.json.
//
// State replay uses the C3 committed view. The in-memory state view is
// snapshotted before a batch and restored when the transaction is aborted so a
// failed batch cannot leak staged state into the next attempt.

///|
struct TxnRunner {
  applied : Applied
  chain : Array[CompiledNode]
  data_dir : String
  control : String?
  link : PeerLink
  pipeline : String
  owner : String
  group : String
  member_id : String
  mut generation : Int64
  mut producer_id : Int64
  mut producer_epoch : Int32
  seq_sinks : Array[Int32]
  mut seq_state : Int32
  sink_topics : Array[String]
  state_topic : String?
  source_topic : String
  source_kind : String
  source_from : String
  resume_flag : Bool
  mut state : StateContext?
  mut graph_runtime : GraphRuntime?
  mut cursor : Int64
}

///|
/// What one transactional batch produced: one record array per sink in
/// declaration order (a linear spec fans the same batch out to every sink; a
/// graph routes per sink node), the state entries to stage, and any transform
/// dead letters (which the transactional closure refuses to write).
priv struct TxnOutcome {
  sink_records : Array[Array[@protocol.Record]]
  staged : Array[@operator.StateEntry]
  dead_letters : Array[@protocol.Record]
}

///|
const TXN_PIPELINE_BATCH : Int32 = 1000

///|
fn txn_note(point : String) -> Unit {
  // diagnostics go to stderr: pipeline run's stdout is the sink's data stream
  warn("txn-fault: \{point} (waiting for the harness)\n")
}

///|
/// Crash-injection point: with MOONFLUX_TXN_FAULT=<point> the run announces
/// the point and pauses long enough for a harness to kill -9 it exactly there.
fn txn_fault(point : String) -> Unit {
  match @env.get_env_var("MOONFLUX_TXN_FAULT") {
    Some(v) if v == point => {
      txn_note(point)
      cli_sleep_ms(8000)
    }
    _ => ()
  }
}

///|
fn txn_client_error_reply(e : @client.ClientError) -> (Int32, String) {
  match e {
    @client.Server(code, msg) => (code, msg)
    @client.Protocol(msg) => (@client.ERR_BAD_PAYLOAD, msg)
    @client.Transport(msg) => (@client.ERR_STORAGE, msg)
  }
}

///|
fn txn_control_error_reply(e : ControlCallError) -> (Int32, String) {
  match e {
    ControlTransport(msg) =>
      (@client.ERR_STORAGE, "transaction coordinator unreachable: \{msg}")
    ControlRefused(_prefix, code, msg) => (code, msg)
  }
}

///|
fn txn_producer_error_reply(e : @log.ProducerError) -> (Int32, String) {
  producer_refusal(e)
}

///|
fn TxnRunner::remote_call(
  self : TxnRunner,
  sc : String,
  cmd : Int32,
  payload : Bytes,
) -> Result[Bytes, (Int32, String)] {
  match control_call_secure_coded(sc, cmd, payload, self.link) {
    Ok(bytes) => Ok(bytes)
    Err(e) => Err(txn_control_error_reply(e))
  }
}

///|
fn TxnRunner::coord_begin(
  self : TxnRunner,
  timeout_ms : Int64,
) -> Result[TxnRecord, (Int32, String)] {
  match self.control {
    None =>
      match
        txn_begin_owned(
          self.data_dir,
          self.producer_id,
          self.producer_epoch,
          timeout_ms,
          self.owner,
          now_ms(),
          fn() { Ok(()) },
        ) {
        Ok(record) => Ok(record)
        Err(e) => Err(txn_error_reply(e))
      }
    Some(sc) =>
      match
        self.remote_call(
          sc,
          @client.CMD_TXN_BEGIN,
          txn_begin_request_bytes(
            self.producer_id,
            self.producer_epoch,
            timeout_ms,
            self.owner,
          ),
        ) {
        Ok(payload) => parse_txn_record_reply(payload)
        Err(e) => Err(e)
      }
  }
}

///|
fn TxnRunner::coord_add_partitions(
  self : TxnRunner,
  txn_id : String,
  partitions : Array[TxnPartition],
) -> Result[TxnRecord, (Int32, String)] {
  match self.control {
    None =>
      match
        txn_add_partitions(
          self.data_dir,
          txn_id,
          self.producer_id,
          self.producer_epoch,
          partitions,
          now_ms(),
          fn() { Ok(()) },
        ) {
        Ok(record) => Ok(record)
        Err(e) => Err(txn_error_reply(e))
      }
    Some(sc) =>
      match
        self.remote_call(
          sc,
          @client.CMD_TXN_ADD_PARTITIONS,
          txn_add_partitions_request_bytes(
            txn_id,
            self.producer_id,
            self.producer_epoch,
            partitions,
          ),
        ) {
        Ok(payload) => parse_txn_record_reply(payload)
        Err(e) => Err(e)
      }
  }
}

///|
fn TxnRunner::coord_commit(
  self : TxnRunner,
  txn_id : String,
  group : String,
  member_id : String,
  generation : Int64,
  offsets : Array[TxnOffset],
) -> Result[TxnRecord, (Int32, String)] {
  match self.control {
    None =>
      match
        txn_commit_with_offsets(
          self.data_dir,
          txn_id,
          self.producer_id,
          self.producer_epoch,
          group,
          offsets,
          now_ms(),
          fn() { Ok(()) },
        ) {
        Ok(record) => Ok(record)
        Err(e) => Err(txn_error_reply(e))
      }
    Some(sc) =>
      match
        self.remote_call(
          sc,
          @client.CMD_TXN_COMMIT,
          txn_commit_request_bytes(
            txn_id,
            self.producer_id,
            self.producer_epoch,
            group,
            member_id,
            generation,
            offsets,
          ),
        ) {
        Ok(payload) => parse_txn_record_reply(payload)
        Err(e) => Err(e)
      }
  }
}

///|
fn TxnRunner::coord_abort(
  self : TxnRunner,
  txn_id : String,
  producer_id : Int64,
  producer_epoch : Int32,
) -> Result[TxnRecord, (Int32, String)] {
  match self.control {
    None =>
      match
        txn_abort(
          self.data_dir,
          txn_id,
          producer_id,
          producer_epoch,
          now_ms(),
          fn() { Ok(()) },
        ) {
        Ok(record) => Ok(record)
        Err(e) => Err(txn_error_reply(e))
      }
    Some(sc) =>
      match
        self.remote_call(
          sc,
          @client.CMD_TXN_ABORT,
          txn_abort_request_bytes(txn_id, producer_id, producer_epoch),
        ) {
        Ok(payload) => parse_txn_record_reply(payload)
        Err(e) => Err(e)
      }
  }
}

///|
fn TxnRunner::coord_status(
  self : TxnRunner,
  txn_id : String,
) -> Result[TxnRecord, (Int32, String)] {
  match self.control {
    None =>
      match txn_status(self.data_dir, txn_id, now_ms(), fn() { Ok(()) }) {
        Ok(record) => Ok(record)
        Err(e) => Err(txn_error_reply(e))
      }
    Some(sc) =>
      match
        self.remote_call(
          sc,
          @client.CMD_TXN_STATUS,
          txn_status_request_bytes(txn_id),
        ) {
        Ok(payload) => parse_txn_record_reply(payload)
        Err(e) => Err(e)
      }
  }
}

///|
fn TxnRunner::coord_list(
  self : TxnRunner,
  state : String,
) -> Result[Array[TxnRecord], (Int32, String)] {
  match self.control {
    None =>
      match
        txn_list_owned(self.data_dir, self.owner, state, now_ms(), fn() {
          Ok(())
        }) {
        Ok(records) => Ok(records)
        Err(e) => Err(txn_error_reply(e))
      }
    Some(sc) =>
      match
        self.remote_call(
          sc,
          @client.CMD_TXN_LIST,
          txn_list_request_bytes(self.owner, state),
        ) {
        Ok(payload) => parse_txn_list_reply(payload)
        Err(e) => Err(e)
      }
  }
}

///|
fn TxnRunner::coord_offsets(
  self : TxnRunner,
  group : String,
) -> Result[Array[TxnOffset], (Int32, String)] {
  match self.control {
    None =>
      match
        txn_offsets_for_group(self.data_dir, group, now_ms(), fn() { Ok(()) }) {
        Ok(offsets) => Ok(offsets)
        Err(e) => Err(txn_error_reply(e))
      }
    Some(sc) =>
      match
        self.remote_call(
          sc,
          @client.CMD_TXN_OFFSET_FETCH,
          txn_offsets_fetch_request_bytes(group),
        ) {
        Ok(payload) => parse_txn_offsets_reply(payload)
        Err(e) => Err(e)
      }
  }
}

///|
fn TxnRunner::init_producer(self : TxnRunner) -> Result[Unit, String] {
  match self.control {
    None =>
      match allocate_producer_identity(self.data_dir, -1L, fn() { Ok(()) }) {
        Ok(allocation) => {
          self.producer_id = allocation.producer_id
          self.producer_epoch = allocation.producer_epoch
          Ok(())
        }
        Err(e) => Err("InitProducerId: \{e}")
      }
    Some(sc) =>
      match
        self.remote_call(
          sc,
          @client.CMD_INIT_PRODUCER,
          @client.encode_init_producer(-1L),
        ) {
        Ok(payload) =>
          match @client.decode_producer_identity(payload) {
            Ok((pid, epoch)) => {
              self.producer_id = pid
              self.producer_epoch = epoch
              Ok(())
            }
            Err(e) => Err("InitProducerId reply: \{e}")
          }
        Err((_code, msg)) => Err("InitProducerId: \{msg}")
      }
  }
}

///|
/// Resolves one topic's partition count in this run's data plane: local disk
/// (`max partition dir + 1`, 0 when the topic has never been opened) or the
/// cluster's declaration list.
fn TxnRunner::topic_partitions(
  self : TxnRunner,
  topic : String,
) -> Result[Int32, String] {
  if self.control is None {
    Ok(disk_partition_end(self.data_dir, topic))
  } else {
    match self.control {
      Some(sc) =>
        match self.remote_call(sc, @client.CMD_TOPIC_LIST, b"") {
          Ok(payload) =>
            match @client.decode_wire_topics(payload) {
              Ok(topics) => {
                for t in topics {
                  if t.name == topic {
                    return Ok(t.partitions)
                  }
                }
                Err("topic \{topic} is not declared")
              }
              Err(e) => Err("topic list: \{e}")
            }
          Err((_code, msg)) => Err("topic list: \{msg}")
        }
      None => Err("no control plane")
    }
  }
}

///|
fn TxnRunner::write_marker(
  self : TxnRunner,
  topic : String,
  partition : Int32,
  txn_id : String,
  commit : Bool,
) -> Result[Unit, (Int32, String)] {
  match self.control {
    None => {
      let log = match open_partition_log(self.data_dir, topic, partition) {
        Ok(log) => log
        Err(e) => return Err((@client.ERR_STORAGE, "open \{topic}: \{e}"))
      }
      match
        log.append_txn_marker(@utf8.encode(txn_id[0:txn_id.length()]), commit) {
        Ok(_) => Ok(())
        Err(@log.Invalid(msg)) =>
          Err((@client.ERR_BAD_PAYLOAD, "marker refused: \{msg}"))
        Err(@log.StorageFailure(msg)) =>
          Err((@client.ERR_STORAGE, "marker append: \{msg}"))
        Err(e) => Err(txn_producer_error_reply(e))
      }
    }
    Some(sc) => {
      // A leader can be briefly unavailable while a lease is renewed or a
      // leader move settles; markers are idempotent, so retry the lease /
      // coordinator-unreachable classes a bounded number of times.
      let mut last : (Int32, String) = (@client.ERR_STORAGE, "no leader")
      for _ in 0..<80 {
        let leader = match leader_address(sc, topic, partition, self.link) {
          Ok(addr) if addr.length() > 0 => addr
          Ok(_) => {
            last = (
              @client.ERR_STORAGE,
              "\{topic}[\{partition}] has no leader yet",
            )
            cli_sleep_ms(250)
            continue
          }
          Err(e) => {
            last = (@client.ERR_STORAGE, "leader lookup: \{e}")
            cli_sleep_ms(250)
            continue
          }
        }
        match
          control_call_secure_coded(
            leader,
            @client.CMD_TXN_MARKER,
            txn_marker_request_bytes(topic, partition, txn_id, commit),
            self.link,
          ) {
          Ok(_) => return Ok(())
          Err(e) => {
            let (code, msg) = txn_control_error_reply(e)
            last = (code, msg)
            if code == @client.ERR_WRONG_ROLE || code == @client.ERR_STORAGE {
              cli_sleep_ms(250)
              continue
            }
            return Err(last)
          }
        }
      }
      Err(last)
    }
  }
}

///|
/// Writes one data batch (output or state) as transactional MFB v2 data under
/// the open transaction. Local mode appends to the partition log directly;
/// cluster mode resolves the leader and sends through the C1 producer state
/// machine with the attached identity and this partition's next sequence.
fn TxnRunner::write_data(
  self : TxnRunner,
  topic : String,
  partition : Int32,
  records : Array[@protocol.Record],
  txn_id : String,
  seq_slot : Int32,
) -> Result[(Int64, Int32), (Int32, String)] {
  if records.length() == 0 {
    return Ok((-1L, 0))
  }
  let txn_bytes = @utf8.encode(txn_id[0:txn_id.length()])
  if self.control is None {
    let log = match open_partition_log(self.data_dir, topic, partition) {
      Ok(log) => log
      Err(e) => return Err((@client.ERR_STORAGE, "open \{topic}: \{e}"))
    }
    let seq = if seq_slot < 0 {
      self.seq_state
    } else {
      self.seq_sinks[seq_slot]
    }
    match
      log.append_transactional(
        records,
        self.producer_id,
        self.producer_epoch,
        seq,
        txn_bytes,
      ) {
      Ok(@log.IdempotentAppend::Appended(base)) => {
        if seq_slot < 0 {
          self.seq_state += records.length()
        } else {
          self.seq_sinks[seq_slot] += records.length()
        }
        Ok((base, records.length()))
      }
      Ok(@log.IdempotentAppend::Duplicate(base, count)) => Ok((base, count))
      Err(e) => Err(txn_producer_error_reply(e))
    }
  } else {
    match self.control {
      Some(sc) => {
        let mut last : (Int32, String) = (@client.ERR_STORAGE, "no leader")
        for _ in 0..<40 {
          let leader = match leader_address(sc, topic, partition, self.link) {
            Ok(addr) if addr.length() > 0 => addr
            Ok(_) => {
              last = (
                @client.ERR_STORAGE,
                "\{topic}[\{partition}] has no leader yet",
              )
              cli_sleep_ms(250)
              continue
            }
            Err(e) => {
              last = (@client.ERR_STORAGE, "leader lookup: \{e}")
              cli_sleep_ms(250)
              continue
            }
          }
          let (host, port) = parse_listen_addr(leader)
          let producer = match
            connect_producer_transport(
              host,
              port,
              self.link.token,
              self.link.tls,
            ) {
            Ok(producer) => producer
            Err(e) => {
              last = txn_client_error_reply(e)
              cli_sleep_ms(250)
              continue
            }
          }
          let seq = if seq_slot < 0 {
            self.seq_state
          } else {
            self.seq_sinks[seq_slot]
          }
          match
            producer.attach_idempotent(
              self.producer_id,
              self.producer_epoch,
              seq,
            ) {
            Ok(_) => ()
            Err(e) => {
              producer.close()
              return Err(txn_client_error_reply(e))
            }
          }
          let sent = producer.send_transactional_batch_partition(
            topic, partition, records, txn_bytes,
          )
          producer.close()
          match sent {
            Ok((base, count)) => {
              if seq_slot < 0 {
                self.seq_state += count
              } else {
                self.seq_sinks[seq_slot] += count
              }
              return Ok((base, count))
            }
            Err(e) => {
              let (code, msg) = txn_client_error_reply(e)
              last = (code, msg)
              // A leader that lost its lease answers WRONG_ROLE; re-resolve
              // and retry the same sequence (the producer state dedups).
              if code == @client.ERR_WRONG_ROLE {
                cli_sleep_ms(250)
                continue
              }
              return Err(last)
            }
          }
        }
        Err(last)
      }
      None => Err((@client.ERR_STORAGE, "no control plane"))
    }
  }
}

///|
/// Reads one committed-visibility window from the source (partition 0 of the
/// single-partition narrow closure). Returns records plus the raw scan end,
/// which is the next cursor after the batch: it advances across aborted input
/// records and never passes the source's LSO.
fn TxnRunner::pull_source(
  self : TxnRunner,
) -> Result[(Array[@protocol.Record], Int64), (Int32, String)] {
  if self.control is None {
    let log = match open_topic_log_shared(self.data_dir, self.source_topic) {
      Ok(log) => log
      Err(e) =>
        return Err((@client.ERR_STORAGE, "source \{self.source_topic}: \{e}"))
    }
    match
      log.read_committed_bounded(
        self.cursor,
        TXN_PIPELINE_BATCH,
        @client.FETCH_WINDOW_BYTES,
      ) {
      Ok(window) => {
        let records : Array[@protocol.Record] = []
        for entry in window.entries {
          records.push(entry.record)
        }
        Ok((records, window.scan_end))
      }
      Err(e) => Err((@client.ERR_STORAGE, "source read: \{e}"))
    }
  } else {
    match self.control {
      Some(sc) => {
        let mut last : (Int32, String) = (@client.ERR_STORAGE, "no leader")
        for _ in 0..<40 {
          let leader = match
            leader_address(sc, self.source_topic, 0, self.link) {
            Ok(addr) if addr.length() > 0 => addr
            Ok(_) => {
              last = (@client.ERR_STORAGE, "source has no leader yet")
              cli_sleep_ms(250)
              continue
            }
            Err(e) => {
              last = (@client.ERR_STORAGE, "source leader lookup: \{e}")
              cli_sleep_ms(250)
              continue
            }
          }
          let (host, port) = parse_listen_addr(leader)
          let consumer = match
            connect_consumer_transport(
              host,
              port,
              self.link.token,
              self.link.tls,
            ) {
            Ok(consumer) => consumer
            Err(e) => {
              last = txn_client_error_reply(e)
              cli_sleep_ms(250)
              continue
            }
          }
          let fetched = consumer.fetch_partition_read_committed_window(
            self.source_topic,
            0,
            self.cursor,
            TXN_PIPELINE_BATCH,
          )
          consumer.close()
          match fetched {
            Ok(window) => {
              let records : Array[@protocol.Record] = []
              for entry in window.entries {
                records.push(entry.record)
              }
              return Ok((records, window.scan_end))
            }
            Err(e) => {
              last = txn_client_error_reply(e)
              cli_sleep_ms(250)
              continue
            }
          }
        }
        Err(last)
      }
      None => Err((@client.ERR_STORAGE, "no control plane"))
    }
  }
}

///|
fn TxnRunner::source_initial_cursor(self : TxnRunner) -> Result[Int64, String] {
  match self.source_kind {
    "group" => {
      let offsets = match self.coord_offsets(self.group) {
        Ok(offsets) => offsets
        Err((_code, msg)) => return Err("committed offsets: \{msg}")
      }
      for offset in offsets {
        if offset.topic == self.source_topic && offset.partition == 0 {
          return Ok(offset.offset)
        }
      }
      Ok(0L)
    }
    _ => {
      if self.resume_flag {
        match self.state {
          Some(ctx) =>
            match ctx.progress() {
              Some(next) => return Ok(next)
              None => ()
            }
          None => ()
        }
      }
      match self.source_from {
        "beginning" =>
          if self.control is None {
            match open_topic_log_shared(self.data_dir, self.source_topic) {
              Ok(log) => Ok(log.first_offset())
              Err(e) => Err("source \{self.source_topic}: \{e}")
            }
          } else {
            Ok(0L)
          }
        "end" =>
          if self.control is None {
            match open_topic_log_shared(self.data_dir, self.source_topic) {
              Ok(log) => Ok(log.high_watermark())
              Err(e) => Err("source \{self.source_topic}: \{e}")
            }
          } else {
            match self.control {
              Some(sc) =>
                match watermarks_of(sc, self.source_topic, 0, self.link) {
                  Ok((_hw, leo)) => Ok(leo)
                  Err(e) => Err("source watermarks: \{e}")
                }
              None => Err("no control plane")
            }
          }
        _ => {
          let text = self.source_from[7:self.source_from.length()].to_owned()
          match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
            Ok(n) => Ok(n.to_int64())
            Err(_) =>
              Err("source from=\"{self.source_from}\" is not a position")
          }
        }
      }
    }
  }
}

///|
fn txn_snapshot_view(ctx : StateContext) -> Map[String, Bytes] {
  let copy : Map[String, Bytes] = Map::new()
  for key, value in ctx.view {
    copy[key] = value
  }
  copy
}

///|
fn txn_restore_view(ctx : StateContext, snap : Map[String, Bytes]) -> Unit {
  ctx.view.clear()
  for key, value in snap {
    ctx.view[key] = value
  }
}

///|
fn txn_state_records(
  entries : Array[@operator.StateEntry],
) -> Array[@protocol.Record] {
  let now = @env.now().reinterpret_as_int64()
  let records : Array[@protocol.Record] = []
  for e in entries {
    records.push(@protocol.Record::{
      timestamp: now,
      key: e.key,
      value: e.value,
      headers: [],
    })
  }
  records
}

///|
/// Applies one local batch through the same row runtime the at-least-once
/// runner uses. Columnar is deliberately not used: a transactional batch is
/// one transaction and row is the semantic authority. A linear spec fans the
/// transformed batch out to every sink; a graph routes each record to its
/// sink nodes and returns one record array per sink in declaration order.
fn TxnRunner::apply_batch(
  self : TxnRunner,
  records : Array[@protocol.Record],
) -> Result[TxnOutcome, String] {
  match self.graph_runtime {
    Some(runtime) => {
      let rights : Map[String, Array[@protocol.Record]] = Map([])
      match runtime.apply(records, rights, false, false, None, self.state) {
        Ok(batch) => {
          let sink_records : Array[Array[@protocol.Record]] = []
          for recs in batch.sink_records {
            sink_records.push(recs)
          }
          Ok(TxnOutcome::{
            sink_records,
            staged: batch.staged,
            dead_letters: batch.dead_letters,
          })
        }
        Err(e) => Err(e)
      }
    }
    None =>
      match
        apply_nodes_watermark(
          self.chain,
          records,
          self.state,
          None,
          false,
          self.pipeline,
          state_scope_of(self.applied),
          None,
          false,
          false,
        ) {
        Ok(batch) => {
          let sink_records : Array[Array[@protocol.Record]] = []
          for _ in self.sink_topics {
            sink_records.push(batch.records)
          }
          Ok(TxnOutcome::{
            sink_records,
            staged: batch.staged,
            dead_letters: batch.dead_letters,
          })
        }
        Err(e) => Err(e)
      }
  }
}

///|
fn TxnRunner::group_member(self : TxnRunner) -> @client.WireGroupMember {
  @client.WireGroupMember::{
    id: self.member_id,
    address: "task:\{runner_pid()}",
  }
}

///|
fn TxnRunner::group_join(self : TxnRunner) -> Result[Unit, String] {
  if self.control is None {
    return Err(
      "transactional group source needs a control plane for the group coordinator (pass --control <sc> with --cluster-data)",
    )
  }
  let join = @client.GroupJoin::{
    group: self.group,
    member: self.group_member(),
    topics: [self.source_topic],
  }
  let payload = match
    self.remote_call(
      self.control.unwrap(),
      @client.CMD_GROUP_JOIN,
      @client.encode_group_join(join),
    ) {
    Ok(payload) => payload
    Err((_code, msg)) => return Err("group join: \{msg}")
  }
  let view = match @client.decode_group_view(payload) {
    Ok(view) => view
    Err(e) => return Err("group join: \{e}")
  }
  self.generation = view.epoch
  self.check_assignment(view)
}

///|
fn TxnRunner::check_assignment(
  self : TxnRunner,
  view : @client.GroupView,
) -> Result[Unit, String] {
  if view.partitions.length() != 1 ||
    view.partitions[0].topic != self.source_topic ||
    view.partitions[0].partition != 0 {
    return Err(
      "transactional group source requires exactly one assigned partition (topic \{self.source_topic}[0]); this member holds \{view.partitions.length()} of another partition shape — the C4 narrow closure is single-partition and single-writer",
    )
  }
  Ok(())
}

///|
/// Refreshes membership before a batch or while idle. A generation move or a
/// lost partition is an error: the member must not begin a new transaction
/// under an assignment it no longer holds. A transaction already open is
/// fenced at commit by the coordinator's group fence instead.
fn TxnRunner::group_heartbeat(self : TxnRunner) -> Result[Unit, String] {
  if self.group.length() == 0 {
    return Ok(())
  }
  let sc = match self.control {
    Some(sc) => sc
    None => return Err("group heartbeat needs a control plane")
  }
  let beat = @client.GroupHeartbeat::{
    group: self.group,
    member: self.group_member(),
  }
  let payload = match
    self.remote_call(
      sc,
      @client.CMD_GROUP_HEARTBEAT,
      @client.encode_group_heartbeat(beat),
    ) {
    Ok(payload) => payload
    Err((_code, msg)) => return Err("group heartbeat: \{msg}")
  }
  let view = match @client.decode_group_view(payload) {
    Ok(view) => view
    Err(e) => return Err("group heartbeat: \{e}")
  }
  if view.epoch != self.generation {
    return Err(
      "group \{self.group} moved from generation \{self.generation} to \{view.epoch} (rebalance while the member was working); refusing further work under a stale assignment",
    )
  }
  self.check_assignment(view)
}

///|
fn TxnRunner::group_leave(self : TxnRunner) -> Unit {
  if self.group.length() == 0 {
    return
  }
  match self.control {
    Some(sc) => {
      let beat = @client.GroupHeartbeat::{
        group: self.group,
        member: self.group_member(),
      }
      let _ = self.remote_call(
        sc,
        @client.CMD_GROUP_LEAVE,
        @client.encode_group_heartbeat(beat),
      )
    }
    None => ()
  }
}

///|
/// C4 startup recovery: list this owner's transactions and finish whatever a
/// crash left in flight. Committed/aborted decisions get their missing
/// markers (idempotent); an open transaction from a previous run is aborted
/// and its participants get abort markers, so its data stays invisible and
/// LSO advances. New runs use a fresh producer id, so aborting the old
/// producer's open transaction is allowed by the coordinator's epoch fence.
fn TxnRunner::recover(self : TxnRunner) -> Result[Unit, String] {
  let records = match self.coord_list("all") {
    Ok(records) => records
    Err((_code, msg)) => return Err("recovery: list transactions: \{msg}")
  }
  for rec in records {
    match rec.state {
      "committed" =>
        for p in rec.partitions {
          match self.write_marker(p.topic, p.partition, rec.txn_id, true) {
            Ok(_) => ()
            Err((_code, msg)) =>
              return Err(
                "recovery: commit marker \{p.topic}[\{p.partition}] txn \{rec.txn_id}: \{msg}",
              )
          }
        }
      "aborted" =>
        for p in rec.partitions {
          match self.write_marker(p.topic, p.partition, rec.txn_id, false) {
            Ok(_) => ()
            Err((_code, msg)) =>
              return Err(
                "recovery: abort marker \{p.topic}[\{p.partition}] txn \{rec.txn_id}: \{msg}",
              )
          }
        }
      _ => {
        // open: decide it aborted (or observe a state that changed meanwhile)
        let decided = match
          self.coord_abort(rec.txn_id, rec.producer_id, rec.producer_epoch) {
          Ok(record) => record
          Err((_code, msg)) =>
            match self.coord_status(rec.txn_id) {
              Ok(record) => record
              Err((_c2, m2)) =>
                return Err(
                  "recovery: abort open txn \{rec.txn_id}: \{msg}; status: \{m2}",
                )
            }
        }
        if decided.state == "committed" {
          for p in decided.partitions {
            match
              self.write_marker(p.topic, p.partition, decided.txn_id, true) {
              Ok(_) => ()
              Err((_code, msg)) =>
                return Err(
                  "recovery: commit marker txn \{decided.txn_id}: \{msg}",
                )
            }
          }
        } else {
          for p in decided.partitions {
            match
              self.write_marker(p.topic, p.partition, decided.txn_id, false) {
              Ok(_) => ()
              Err((_code, msg)) =>
                return Err(
                  "recovery: abort marker txn \{decided.txn_id}: \{msg}",
                )
            }
          }
        }
      }
    }
  }
  Ok(())
}

///|
fn TxnRunner::open_state_ctx(self : TxnRunner) -> Result[Unit, String] {
  match self.state_topic {
    None => Ok(())
    Some(topic) => {
      let ctx = match self.control {
        None =>
          match StateContext::open(self.data_dir, topic, None) {
            Ok(ctx) => ctx
            Err(e) => return Err("state \{topic}: \{e}")
          }
        Some(sc) =>
          match StateContext::open_remote(sc, topic, self.link) {
            Ok(ctx) => ctx
            Err(e) => return Err("state \{topic}: \{e}")
          }
      }
      self.state = Some(ctx)
      Ok(())
    }
  }
}

///|
/// Reverts staged in-memory state after a batch whose transaction did not
/// commit. The state topic itself only ever held transactional frames; the
/// view must not carry the failed batch's rows into the next attempt.
fn TxnRunner::rollback_state(
  self : TxnRunner,
  snap : Map[String, Bytes]?,
) -> Unit {
  match (self.state, snap) {
    (Some(ctx), Some(snap)) => txn_restore_view(ctx, snap)
    _ => ()
  }
}

///|
/// Aborts an open transaction after a pre-commit failure and writes abort
/// markers for its participants (best effort, but reported). If the status
/// check shows the decision was already committed (a lost commit reply is not
/// possible here today, but the recovery path is shared), finish its commit
/// markers instead of pretending it aborted.
fn TxnRunner::abort_open(
  self : TxnRunner,
  txn_id : String,
  participants : Array[TxnPartition],
  snap : Map[String, Bytes]?,
) -> Result[Unit, String] {
  self.rollback_state(snap)
  let decided = match
    self.coord_abort(txn_id, self.producer_id, self.producer_epoch) {
    Ok(record) => record
    Err((_code, msg)) =>
      match self.coord_status(txn_id) {
        Ok(record) => record
        Err((_c2, m2)) =>
          return Err("abort txn \{txn_id}: \{msg}; status: \{m2}")
      }
  }
  let commit = decided.state == "committed"
  let parts = if decided.partitions.length() > 0 {
    decided.partitions
  } else {
    participants
  }
  let mut first_err = ""
  for p in parts {
    match self.write_marker(p.topic, p.partition, txn_id, commit) {
      Ok(_) => ()
      Err((_code, msg)) =>
        if first_err.length() == 0 {
          first_err = "marker \{p.topic}[\{p.partition}]: \{msg}"
        }
    }
  }
  if first_err.length() > 0 {
    Err(first_err)
  } else {
    Ok(())
  }
}

///|
/// One input batch as one transaction. Returns Ok(progressed). A failure before
/// the durable commit decision aborts and hides everything; a failure after it
/// leaves the committed decision for the next run's recovery to finish markers.
/// C5a: every non-empty sink output (linear fan-out or graph branches), the
/// staged state, the topic-source progress and the group offsets are decided
/// by one commit; each participant exposes its records at its own commit
/// marker, and recovery completes the remaining markers.
fn TxnRunner::deliver_batch(
  self : TxnRunner,
  records : Array[@protocol.Record],
  next_cursor : Int64,
) -> Result[Unit, String] {
  let snap : Map[String, Bytes]? = match self.state {
    Some(ctx) => Some(txn_snapshot_view(ctx))
    None => None
  }
  let batch = match self.apply_batch(records) {
    Ok(batch) => batch
    Err(e) => {
      self.rollback_state(snap)
      return Err("transform: \{e}")
    }
  }
  if batch.dead_letters.length() > 0 {
    self.rollback_state(snap)
    return Err(
      "transactional mode does not write dead letters; a transform produced one",
    )
  }
  if batch.sink_records.length() != self.sink_topics.length() {
    self.rollback_state(snap)
    return Err(
      "internal: batch produced \{batch.sink_records.length()} sink output(s) for \{self.sink_topics.length()} sink(s)",
    )
  }
  let state_entries : Array[@operator.StateEntry] = []
  for e in batch.staged {
    state_entries.push(e)
  }
  if self.source_kind == "topic" {
    // Topic source progress is a state record in the SAME transaction as the
    // state and output it describes. The runner reserves this key.
    state_entries.push(@operator.StateEntry::{
      key: @utf8.encode(STATE_PROGRESS_KEY),
      value: @utf8.encode(next_cursor.to_string()),
    })
  }
  let participants : Array[TxnPartition] = []
  for i, recs in batch.sink_records {
    if recs.length() > 0 {
      participants.push(TxnPartition::{
        topic: self.sink_topics[i],
        partition: 0,
      })
    }
  }
  if state_entries.length() > 0 {
    match self.state_topic {
      Some(topic) => participants.push(TxnPartition::{ topic, partition: 0, })
      None => {
        self.rollback_state(snap)
        return Err("internal: state entries without a state topic")
      }
    }
  }
  let offsets : Array[TxnOffset] = if self.group.length() > 0 {
    [
      TxnOffset::{
        group: self.group,
        topic: self.source_topic,
        partition: 0,
        offset: next_cursor,
      },
    ]
  } else {
    []
  }
  if participants.length() == 0 && offsets.length() == 0 {
    // Nothing to decide (an empty filtered batch with no progress): no
    // transaction is needed and no marker exists for it.
    return Ok(())
  }
  let record = match self.coord_begin(0L) {
    Ok(record) => record
    Err((_code, msg)) => {
      self.rollback_state(snap)
      return Err("begin: \{msg}")
    }
  }
  let txn_id = record.txn_id
  // From here on every failure before a successful commit must abort.
  if participants.length() > 0 {
    match self.coord_add_partitions(txn_id, participants) {
      Ok(_) => ()
      Err((_code, msg)) => {
        let _ = self.abort_open(txn_id, participants, snap)
        return Err("AddPartitions: \{msg}")
      }
    }
  }
  let mut wrote_any = false
  for i, recs in batch.sink_records {
    if recs.length() > 0 {
      match self.write_data(self.sink_topics[i], 0, recs, txn_id, i) {
        Ok(_) => ()
        Err((_code, msg)) => {
          let _ = self.abort_open(txn_id, participants, snap)
          return Err("output write \{self.sink_topics[i]}: \{msg}")
        }
      }
      if !wrote_any {
        wrote_any = true
        txn_fault("after-first-output")
      }
    }
  }
  txn_fault("after-output")
  if state_entries.length() > 0 {
    let topic = match self.state_topic {
      Some(topic) => topic
      None => ""
    }
    match
      self.write_data(topic, 0, txn_state_records(state_entries), txn_id, -1) {
      Ok(_) => ()
      Err((_code, msg)) => {
        let _ = self.abort_open(txn_id, participants, snap)
        return Err("state write: \{msg}")
      }
    }
  }
  txn_fault("after-state")
  txn_fault("before-commit")
  match
    self.coord_commit(
      txn_id,
      self.group,
      self.member_id,
      self.generation,
      offsets,
    ) {
    Ok(_) => ()
    Err((code, msg)) => {
      let abort_note = match self.abort_open(txn_id, participants, snap) {
        Ok(_) => ""
        Err(e) => " (abort cleanup: \{e})"
      }
      return Err("commit refused (code \{code}): \{msg}\{abort_note}")
    }
  }
  // The durable decision exists from here on: do not abort, do not restore the
  // view. Missing markers are finished by recovery on the next run.
  txn_fault("after-commit")
  let mut first_marker = true
  for p in participants {
    match self.write_marker(p.topic, p.partition, txn_id, true) {
      Ok(_) => ()
      Err((_code, msg)) =>
        return Err(
          "commit marker \{p.topic}[\{p.partition}] txn \{txn_id}: \{msg} (the decision is durable; restart finishes the marker)",
        )
    }
    if first_marker {
      first_marker = false
      txn_fault("after-first-marker")
    }
  }
  txn_fault("after-markers")
  Ok(())
}

///|
/// Entry point from `pipeline run` for a spec carrying
/// `delivery.transactional: true`. Validates the narrow closure against the
/// actual data plane (topic partition counts, coordinator availability),
/// recovers, then runs the batch loop. Exits the process (cli_exit / fail).
fn txn_pipeline_run(
  applied : Applied,
  chain : Array[CompiledNode],
  data_dir : String,
  control : String?,
  cluster_data : Bool,
  resume_flag : Bool,
  flags : Flags,
  session : RunSession?,
) -> Unit {
  let engine = match flags.get("engine") {
    None => "auto"
    Some(v) => v
  }
  if engine == "columnar" {
    fail("transactional mode uses the row engine; --engine columnar is refused")
  }
  let drain = flags.get("drain") is Some(_)
  let link = peer_link(flags)
  match (control, cluster_data) {
    (Some(_), false) =>
      fail(
        "transactional mode with --control needs --cluster-data (or omit --data-dir so the data plane is the cluster); a local data dir with a remote control plane is not transactional yet",
      )
    _ => ()
  }
  let (source_kind, source_topic, source_from, group) = match
    applied.spec.source {
    TopicSource(name, from) => ("topic", name, from, "")
    GroupSource(name, group) => ("group", name, "beginning", group)
    _ =>
      fail(
        "transactional mode supports only a topic or group source (the parser should have refused this spec)",
      )
  }
  if source_kind == "topic" {
    if !resume_flag {
      fail(
        "transactional topic source needs --resume: progress must live in the state topic so it commits with the output",
      )
    }
    match applied.spec.state {
      Some(_) => ()
      None =>
        fail(
          "transactional topic source needs spec.state.topic (the progress marker is part of the transaction)",
        )
    }
  }
  if source_kind == "group" {
    if control is None {
      fail(
        "transactional group source needs --control <sc> with --cluster-data (the group coordinator and offsets live there)",
      )
    }
  }
  let sink_topics : Array[String] = []
  for s in applied.spec.sinks {
    match s {
      @spec.TopicSink(name) => sink_topics.push(name)
      _ =>
        fail(
          "transactional mode supports only internal topic sinks (the parser should have refused this spec)",
        )
    }
  }
  if sink_topics.length() == 0 {
    fail("transactional mode requires at least one internal topic sink")
  }
  let state_topic = applied.spec.state
  let runner = TxnRunner::{
    applied,
    chain,
    data_dir,
    control,
    link,
    pipeline: applied.pipeline,
    owner: "pipeline:\{applied.pipeline}",
    group,
    member_id: "task-\{applied.pipeline}-\{runner_pid()}",
    generation: 0L,
    producer_id: 0L,
    producer_epoch: 0,
    seq_sinks: Array::make(sink_topics.length(), 0),
    seq_state: 0,
    sink_topics,
    state_topic,
    source_topic,
    source_kind,
    source_from,
    resume_flag,
    state: None,
    graph_runtime: None,
    cursor: 0L,
  }
  // The narrow closure is single-partition per topic. Check against the real
  // data plane (declarations on a cluster, disk dirs locally) and refuse by
  // name rather than silently using partition 0 of a wider topic.
  let source_parts = match runner.topic_partitions(source_topic) {
    Ok(n) => n
    Err(e) => fail("transactional mode: source \{source_topic}: \{e}")
  }
  if source_parts != 1 {
    fail(
      "transactional mode requires a single-partition source topic; \{source_topic} has \{source_parts} partition(s)",
    )
  }
  // C5a: every sink in the closure is its own single-partition internal
  // topic; a multi-partition sink is still refused by name.
  for sink_topic in runner.sink_topics {
    let sink_parts = match runner.topic_partitions(sink_topic) {
      Ok(n) => n
      Err(e) => fail("transactional mode: sink \{sink_topic}: \{e}")
    }
    if sink_parts > 1 || (control is Some(_) && sink_parts != 1) {
      fail(
        "transactional mode requires a single-partition internal sink topic; \{sink_topic} has \{sink_parts} partition(s)",
      )
    }
  }
  match state_topic {
    Some(topic) => {
      let parts = match runner.topic_partitions(topic) {
        Ok(n) => n
        Err(e) => fail("transactional mode: state \{topic}: \{e}")
      }
      if parts > 1 || (control is Some(_) && parts != 1) {
        fail(
          "transactional mode requires a single-partition state topic; \{topic} has \{parts} partition(s)",
        )
      }
    }
    None => ()
  }
  // 1. Finish or retire whatever a previous run left in the coordinator.
  match runner.recover() {
    Ok(_) => ()
    Err(e) => fail("transactional recovery: \{e}")
  }
  // 2. State replay (committed view; C3) then a fresh producer identity.
  match runner.open_state_ctx() {
    Ok(_) => ()
    Err(e) => fail(e)
  }
  // C5a: a transactional graph runs on the row graph runtime with the same
  // compiled chain/state view (single lane; parse-guaranteed partitions=1).
  match runner.applied.graph {
    Some(graph) =>
      match
        GraphRuntime::build(
          graph,
          [runner.chain],
          runner.state,
          state_scope_of(runner.applied),
          runner.applied.spec.watermark_eof_flush,
        ) {
        Ok(runtime) => runner.graph_runtime = Some(runtime)
        Err(e) => fail("graph runtime: \{e}")
      }
    None => ()
  }
  match runner.init_producer() {
    Ok(_) => ()
    Err(e) => fail(e)
  }
  // 3. Group membership (assignment + generation fence).
  if runner.group.length() > 0 {
    match runner.group_join() {
      Ok(_) => ()
      Err(e) => fail(e)
    }
  }
  // 4. Starting cursor.
  match runner.source_initial_cursor() {
    Ok(start) => runner.cursor = start
    Err(e) => fail(e)
  }
  let mut done = false
  while cli_term_requested() == 0 && !done {
    if runner.group.length() > 0 {
      match runner.group_heartbeat() {
        Ok(_) => ()
        Err(e) => fail("transactional group member: \{e}")
      }
    }
    let (records, scan_end) = match runner.pull_source() {
      Ok(parsed) => parsed
      Err((_code, msg)) => fail("transactional source: \{msg}")
    }
    let progressed = scan_end > runner.cursor || records.length() > 0
    if !progressed {
      if drain {
        done = true
        break
      }
      match session {
        Some(run) => run.idle(now_ms(), -1L)
        None => ()
      }
      cli_sleep_ms(50)
      continue
    }
    // read_committed's scan_end is the next offset to ask from: it covers
    // skipped aborted input records and stops at the source's LSO.
    match runner.deliver_batch(records, scan_end) {
      Ok(_) => ()
      Err(e) => {
        match session {
          Some(run) => run.failed(e)
          None => ()
        }
        fail("transactional batch: \{e}")
      }
    }
    runner.cursor = scan_end
    match session {
      Some(run) => run.batch(-1L, now_ms())
      None => ()
    }
  }
  if runner.group.length() > 0 {
    runner.group_leave()
  }
  let reason = if cli_term_requested() != 0 { "signal" } else { "exhausted" }
  match session {
    Some(run) => run.stop(reason, -1L)
    None => ()
  }
  cli_exit(0)
}
