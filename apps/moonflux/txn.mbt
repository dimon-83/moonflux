// SPDX-License-Identifier: Apache-2.0
// C2 transaction coordinator: the decision authority for internal
// transactions. The coordinator (`serve` standalone, or `sc` in a cluster)
// persists begin/add-partitions/commit/abort state to transactions.json
// (atomic temp + fsync + rename), owns commit/abort decisions and timeouts,
// and fences old producer epochs. Partition markers are written separately by
// the producer/client through the partition leaders (a leader accepts a marker
// only when the coordinator's durable decision matches it), so the commit
// decision is durable BEFORE any marker exists — crash recovery can always
// finish a committed transaction and never resurrect an aborted one.
//
// First offsets are NOT duplicated here: the participant partition logs are
// the single truth for data offsets and markers, and C2's LSO scan derives
// first offsets from the transactional frames themselves.

///|
#derive(Debug, Eq)
pub(all) struct TxnPartition {
  topic : String
  partition : Int32
}

///|
/// One committed consumer offset carried by a C4 transaction. `offset` is the
/// NEXT offset to read (the same convention as a group commit): a committed
/// transaction with offset N means everything below N was folded into this
/// transaction's output/state and need not be re-read.
#derive(Debug, Eq)
pub(all) struct TxnOffset {
  group : String
  topic : String
  partition : Int32
  offset : Int64
}

///|
#derive(Debug, Eq)
pub(all) struct TxnRecord {
  txn_id : String
  producer_id : Int64
  producer_epoch : Int32
  txn_epoch : Int32
  /// "open" | "committed" | "aborted"
  mut state : String
  timeout_ms : Int64
  created_ms : Int64
  mut updated_ms : Int64
  /// "" | "explicit" | "timeout"
  mut reason : String
  partitions : Array[TxnPartition]
  /// C4: who this transaction belongs to (`pipeline:<name>`). Used to find
  /// committed/aborted decisions whose markers still need finishing after a
  /// crash, and to list an owner's transactions. Empty for C2 transactions.
  owner : String
  /// C4: consumer group whose offsets this transaction commits. Empty when
  /// the transaction carries no group offsets (e.g. a topic-source run whose
  /// progress lives in the state topic).
  mut group : String
  /// C4: committed next offsets for a group source. Empty for C2/C3
  /// transactions and for topic-source transactions.
  mut offsets : Array[TxnOffset]
}

///|
/// A named transaction-coordinator failure; handlers map these onto the
/// stable wire codes (`bad-payload`, `sequence`, `storage`).
pub(all) suberror TxnError {
  TxnBad(String)
  TxnSequence(String)
  TxnStorage(String)
}

///|
pub impl Show for TxnError with fn output(self, logger) {
  match self {
    TxnBad(msg) => logger.write_string("TxnBad(\{msg})")
    TxnSequence(msg) => logger.write_string("TxnSequence(\{msg})")
    TxnStorage(msg) => logger.write_string("TxnStorage(\{msg})")
  }
}

///|
#derive(Debug, Eq)
struct TxnCoordinator {
  mut next_id : Int64
  txns : Array[TxnRecord]
}

///|
fn txn_state_path(data_dir : String) -> String {
  "\{data_dir}/transactions.json"
}

///|
/// Default open-transaction timeout; begin may request a shorter (or longer,
/// up to one hour) one for tests/operators. A transaction only expires when a
/// coordinator command/status observes the deadline (no background timer, the
/// same level-triggered stance as the other coordinators).
const TXN_DEFAULT_TIMEOUT_MS : Int64 = 60000L

///|
const TXN_MAX_TIMEOUT_MS : Int64 = 3600000L

///|
fn txn_partition_to_json(part : TxnPartition) -> Json {
  let obj : Map[String, Json] = {}
  obj["topic"] = Json::string(part.topic)
  obj["partition"] = Json::number(part.partition.to_double())
  Json::object(obj)
}

///|
fn txn_partition_from_json(json : Json) -> Result[TxnPartition, TxnError] {
  match json {
    Object(obj) => {
      for key, _ in obj {
        if key != "topic" && key != "partition" {
          return Err(TxnBad("transaction partition has unknown field '\{key}'"))
        }
      }
      let topic = match obj.get("topic") {
        Some(String(topic)) => topic
        _ => return Err(TxnBad("transaction partition has no string topic"))
      }
      if !@spec.valid_topic_name(topic) {
        return Err(TxnBad("transaction partition topic '\{topic}' is invalid"))
      }
      let partition = match obj.get("partition") {
        Some(Number(n, ..)) => {
          let i = n.to_int()
          if !n.is_finite() || i.to_double() != n || i < 0 {
            return Err(
              TxnBad(
                "transaction partition index must be a non-negative integer",
              ),
            )
          }
          i
        }
        _ =>
          return Err(TxnBad("transaction partition has no numeric partition"))
      }
      Ok(TxnPartition::{ topic, partition, })
    }
    _ => Err(TxnBad("transaction partition must be an object"))
  }
}

///|
fn txn_offset_to_json(offset : TxnOffset) -> Json {
  let obj : Map[String, Json] = {}
  obj["group"] = Json::string(offset.group)
  obj["topic"] = Json::string(offset.topic)
  obj["partition"] = Json::number(offset.partition.to_double())
  obj["offset"] = Json::number(offset.offset.to_double())
  Json::object(obj)
}

///|
fn txn_offset_from_json(json : Json) -> Result[TxnOffset, TxnError] {
  let obj = match json {
    Object(obj) => obj
    _ => return Err(TxnBad("transaction offset must be an object"))
  }
  for key, _ in obj {
    if key != "group" && key != "topic" && key != "partition" && key != "offset" {
      return Err(TxnBad("transaction offset has unknown field '\{key}'"))
    }
  }
  let group = match obj.get("group") {
    Some(String(text)) if text.length() > 0 && text.length() <= 128 => text
    Some(String(_)) =>
      return Err(TxnBad("transaction offset group must be 1..128 characters"))
    _ => return Err(TxnBad("transaction offset has no string group"))
  }
  let topic = match obj.get("topic") {
    Some(String(topic)) =>
      if @spec.valid_topic_name(topic) {
        topic
      } else {
        return Err(TxnBad("transaction offset topic '\{topic}' is invalid"))
      }
    _ => return Err(TxnBad("transaction offset has no string topic"))
  }
  let partition = match obj.get("partition") {
    Some(Number(n, ..)) => {
      let i = n.to_int()
      if !n.is_finite() || i.to_double() != n || i < 0 {
        return Err(
          TxnBad("transaction offset partition must be a non-negative integer"),
        )
      }
      i
    }
    _ => return Err(TxnBad("transaction offset has no numeric partition"))
  }
  let offset = match obj.get("offset") {
    Some(Number(n, ..)) => {
      let v = n.to_int64()
      if !n.is_finite() || v.to_double() != n || v < 0L {
        return Err(TxnBad("transaction offset must be a non-negative integer"))
      }
      v
    }
    _ => return Err(TxnBad("transaction offset has no numeric offset"))
  }
  Ok(TxnOffset::{ group, topic, partition, offset, })
}

///|
/// The wire/state shape of one transaction record.
pub fn txn_record_json(record : TxnRecord) -> Json {
  let obj : Map[String, Json] = {}
  obj["txn_id"] = Json::string(record.txn_id)
  obj["producer_id"] = Json::number(record.producer_id.to_double())
  obj["producer_epoch"] = Json::number(record.producer_epoch.to_double())
  obj["txn_epoch"] = Json::number(record.txn_epoch.to_double())
  obj["state"] = Json::string(record.state)
  obj["timeout_ms"] = Json::number(record.timeout_ms.to_double())
  obj["created_ms"] = Json::number(record.created_ms.to_double())
  obj["updated_ms"] = Json::number(record.updated_ms.to_double())
  obj["reason"] = Json::string(record.reason)
  let parts : Array[Json] = []
  for part in record.partitions {
    parts.push(txn_partition_to_json(part))
  }
  obj["partitions"] = Json::array(parts)
  obj["owner"] = Json::string(record.owner)
  obj["group"] = Json::string(record.group)
  let offs : Array[Json] = []
  for offset in record.offsets {
    offs.push(txn_offset_to_json(offset))
  }
  obj["offsets"] = Json::array(offs)
  Json::object(obj)
}

///|
/// Parses one transaction record from JSON (the coordinator's reply shape and
/// the persisted state use the same fields). Strict about unknown fields so a
/// typo cannot sit dormant in the state document.
pub fn txn_record_from_json(json : Json) -> Result[TxnRecord, TxnError] {
  let obj = match json {
    Object(obj) => obj
    _ => return Err(TxnBad("transaction record must be an object"))
  }
  let allowed = [
    "txn_id", "producer_id", "producer_epoch", "txn_epoch", "state", "timeout_ms",
    "created_ms", "updated_ms", "reason", "partitions", "owner", "group", "offsets",
  ]
  for key in obj.keys() {
    if !allowed.contains(key) {
      return Err(TxnBad("transaction record has unknown field '\{key}'"))
    }
  }
  let txn_id = match obj.get("txn_id") {
    Some(String(text)) if text.length() > 0 => text
    _ => return Err(TxnBad("transaction record has no txn_id"))
  }
  if txn_id.length() > 256 {
    return Err(TxnBad("transaction txn_id is longer than 256 bytes"))
  }
  let producer_id = match obj.get("producer_id") {
    Some(Number(n, ..)) => {
      let v = n.to_int64()
      if !n.is_finite() || v.to_double() != n || v <= 0L {
        return Err(TxnBad("transaction producer_id must be a positive integer"))
      }
      v
    }
    _ => return Err(TxnBad("transaction record has no producer_id"))
  }
  let producer_epoch = match obj.get("producer_epoch") {
    Some(Number(n, ..)) => {
      let v = n.to_int()
      if !n.is_finite() || v.to_double() != n || v < 0 {
        return Err(TxnBad("transaction producer_epoch must be non-negative"))
      }
      v
    }
    _ => return Err(TxnBad("transaction record has no producer_epoch"))
  }
  let txn_epoch = match obj.get("txn_epoch") {
    Some(Number(n, ..)) => {
      let v = n.to_int()
      if !n.is_finite() || v.to_double() != n || v < 0 {
        return Err(TxnBad("transaction txn_epoch must be non-negative"))
      }
      v
    }
    _ => return Err(TxnBad("transaction record has no txn_epoch"))
  }
  let state = match obj.get("state") {
    Some(String("open")) => "open"
    Some(String("committed")) => "committed"
    Some(String("aborted")) => "aborted"
    _ =>
      return Err(TxnBad("transaction state must be open, committed or aborted"))
  }
  let timeout_ms = match obj.get("timeout_ms") {
    Some(Number(n, ..)) => {
      let v = n.to_int64()
      if !n.is_finite() || v.to_double() != n || v <= 0L {
        return Err(TxnBad("transaction timeout_ms must be positive"))
      }
      v
    }
    _ => return Err(TxnBad("transaction record has no timeout_ms"))
  }
  let created_ms = match obj.get("created_ms") {
    Some(Number(n)) => n.to_int64()
    _ => return Err(TxnBad("transaction record has no created_ms"))
  }
  let updated_ms = match obj.get("updated_ms") {
    Some(Number(n)) => n.to_int64()
    _ => return Err(TxnBad("transaction record has no updated_ms"))
  }
  let reason = match obj.get("reason") {
    None => ""
    Some(String(text)) => text
    _ => return Err(TxnBad("transaction reason must be a string"))
  }
  let partitions : Array[TxnPartition] = []
  match obj.get("partitions") {
    Some(Array(items)) =>
      for item in items {
        let part = match txn_partition_from_json(item) {
          Ok(part) => part
          Err(e) => return Err(e)
        }
        for existing in partitions {
          if existing.topic == part.topic &&
            existing.partition == part.partition {
            return Err(TxnBad("transaction has a duplicate participant"))
          }
        }
        partitions.push(part)
      }
    _ => return Err(TxnBad("transaction record has no partitions array"))
  }
  // C4 fields are optional for records written by C2/C3 (defaults empty).
  let owner = match obj.get("owner") {
    None => ""
    Some(String(text)) =>
      if text.length() <= 160 {
        text
      } else {
        return Err(TxnBad("transaction owner is longer than 160 bytes"))
      }
    _ => return Err(TxnBad("transaction owner must be a string"))
  }
  let group = match obj.get("group") {
    None => ""
    Some(String(text)) =>
      if text.length() <= 128 {
        text
      } else {
        return Err(TxnBad("transaction group is longer than 128 bytes"))
      }
    _ => return Err(TxnBad("transaction group must be a string"))
  }
  let offsets : Array[TxnOffset] = []
  match obj.get("offsets") {
    None => ()
    Some(Array(items)) =>
      for item in items {
        let offset = match txn_offset_from_json(item) {
          Ok(offset) => offset
          Err(e) => return Err(e)
        }
        for existing in offsets {
          if existing.group == offset.group &&
            existing.topic == offset.topic &&
            existing.partition == offset.partition {
            return Err(TxnBad("transaction has a duplicate committed offset"))
          }
        }
        offsets.push(offset)
      }
    _ => return Err(TxnBad("transaction offsets must be an array"))
  }
  if offsets.length() > 0 {
    if group.length() == 0 {
      return Err(TxnBad("transaction with offsets must name its group"))
    }
    for offset in offsets {
      if offset.group != group {
        return Err(
          TxnBad(
            "transaction offset belongs to group '\{offset.group}', not '\{group}'",
          ),
        )
      }
    }
  }
  match (state, reason) {
    ("open", "") => ()
    ("committed", "") => ()
    ("aborted", "explicit") => ()
    ("aborted", "timeout") => ()
    _ =>
      return Err(
        TxnBad(
          "transaction state/reason pair is invalid: state=\{state}, reason=\{reason}",
        ),
      )
  }
  Ok(TxnRecord::{
    txn_id,
    producer_id,
    producer_epoch,
    txn_epoch,
    state,
    timeout_ms,
    created_ms,
    updated_ms,
    reason,
    partitions,
    owner,
    group,
    offsets,
  })
}

///|
/// Parses a coordinator-allocated transaction id (positive decimal integer
/// without leading zeros). Returns `None` for anything else.
fn txn_id_number(text : String) -> Int64? {
  let len = text.length()
  if len == 0 || len > 18 {
    return None
  }
  let first = text[0].to_int()
  if first < 48 || first > 57 || (first == 48 && len > 1) {
    return None
  }
  let mut value = 0L
  for i in 0..<len {
    let c = text[i].to_int()
    if c < 48 || c > 57 {
      return None
    }
    value = value * 10L + (c - 48).to_int64()
  }
  if value <= 0L {
    return None
  }
  Some(value)
}

///|
/// Loads transactions.json. A missing file is an empty coordinator; corrupt or
/// inconsistent state is an error, never silently reset (a reset could forget
/// a committed decision or resurrect an aborted transaction).
fn load_txn_coordinator(data_dir : String) -> Result[TxnCoordinator, TxnError] {
  let path = txn_state_path(data_dir)
  match @fs.exists(path) {
    Ok(false) => return Ok(TxnCoordinator::{ next_id: 1L, txns: [], })
    Ok(true) => ()
    Err(e) => return Err(TxnStorage("stat \{path}: \{e}"))
  }
  let bytes = match @fs.read_file(path) {
    Ok(bytes) => bytes
    Err(e) => return Err(TxnStorage("read \{path}: \{e}"))
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  let json = @json.parse(text[0:text.length()]) catch {
    e => return Err(TxnStorage("corrupt \{path}: \{e}"))
  }
  let obj = match json {
    Object(obj) => obj
    _ => return Err(TxnStorage("corrupt \{path}: must be a JSON object"))
  }
  let next_id = match obj.get("next_id") {
    Some(Number(n, ..)) => {
      let v = n.to_int64()
      if !n.is_finite() || v.to_double() != n || v < 1L || v > 9007199254740991L {
        return Err(
          TxnStorage(
            "corrupt \{path}: next_id must be a positive integer within 2^53",
          ),
        )
      }
      v
    }
    _ => return Err(TxnStorage("corrupt \{path}: missing next_id"))
  }
  let txns : Array[TxnRecord] = []
  match obj.get("transactions") {
    Some(Array(items)) =>
      for item in items {
        let record = match txn_record_from_json(item) {
          Ok(record) => record
          Err(TxnBad(msg)) => return Err(TxnStorage("corrupt \{path}: \{msg}"))
          Err(_) => return Err(TxnStorage("corrupt \{path}"))
        }
        for existing in txns {
          if existing.txn_id == record.txn_id {
            return Err(
              TxnStorage("corrupt \{path}: duplicate txn_id \{record.txn_id}"),
            )
          }
        }
        txns.push(record)
      }
    _ =>
      return Err(TxnStorage("corrupt \{path}: transactions must be an array"))
  }
  let mut max_id = 0L
  for record in txns {
    let id = match txn_id_number(record.txn_id) {
      Some(id) => id
      None =>
        return Err(
          TxnStorage(
            "corrupt \{path}: txn_id '\{record.txn_id}' is not a positive decimal id",
          ),
        )
    }
    if id > max_id {
      max_id = id
    }
  }
  if max_id >= next_id {
    return Err(
      TxnStorage(
        "corrupt \{path}: next_id \{next_id} would reuse an existing txn_id (max \{max_id})",
      ),
    )
  }
  Ok(TxnCoordinator::{ next_id, txns, })
}

///|
fn save_txn_coordinator(
  data_dir : String,
  coordinator : TxnCoordinator,
  fence : () -> Result[Unit, String],
) -> Result[Unit, TxnError] {
  match fence() {
    Ok(_) => ()
    Err(e) => return Err(TxnStorage(e))
  }
  let items : Array[Json] = []
  for record in coordinator.txns {
    items.push(txn_record_json(record))
  }
  let root : Map[String, Json] = {}
  root["next_id"] = Json::number(coordinator.next_id.to_double())
  root["transactions"] = Json::array(items)
  let text = Json::object(root).stringify(indent=2)
  let path = txn_state_path(data_dir)
  let tmp = "\{path}.tmp"
  match @fs.mkdirs(data_dir) {
    Ok(_) => ()
    Err(e) => return Err(TxnStorage("mkdir \{data_dir}: \{e}"))
  }
  match @fs.write_file(tmp, @utf8.encode(text[0:text.length()])) {
    Ok(_) => ()
    Err(e) => return Err(TxnStorage("write \{tmp}: \{e}"))
  }
  match @fs.rename(tmp, path) {
    Ok(_) => Ok(())
    Err(e) => Err(TxnStorage("rename \{tmp} -> \{path}: \{e}"))
  }
}

///|
/// The producer-epoch fence: a transaction may only be begun/decided by the
/// coordinator's current epoch for that producer. Unknown ids and never-issued
/// epochs are refused; a newer epoch immediately fences an older one.
fn txn_check_producer_epoch(
  data_dir : String,
  producer_id : Int64,
  producer_epoch : Int32,
) -> Result[Unit, TxnError] {
  let current = match current_producer_epoch(data_dir, producer_id) {
    Ok(value) => value
    Err(e) => return Err(TxnStorage(e))
  }
  match current {
    None =>
      return Err(
        TxnBad(
          "unknown producer_id \{producer_id}; call InitProducerId before beginning a transaction",
        ),
      )
    Some(epoch) =>
      if producer_epoch < epoch {
        return Err(
          TxnSequence(
            "producer \{producer_id} epoch \{producer_epoch} is fenced by the coordinator's current epoch \{epoch}",
          ),
        )
      } else if producer_epoch > epoch {
        return Err(
          TxnSequence(
            "producer \{producer_id} epoch \{producer_epoch} was never issued by the coordinator (current epoch \{epoch})",
          ),
        )
      }
  }
  Ok(())
}

///|
fn find_txn(coordinator : TxnCoordinator, txn_id : String) -> TxnRecord? {
  for record in coordinator.txns {
    if record.txn_id == txn_id {
      return Some(record)
    }
  }
  None
}

///|
/// Expires every open transaction whose deadline has passed (timeout abort).
/// Returns true when any state changed. There is no background timer: the next
/// coordinator command/status is what observes and persists the deadline
/// (level-triggered, like the other coordinators).
fn sweep_expired_txns(coordinator : TxnCoordinator, now_ms : Int64) -> Bool {
  let mut changed = false
  for record in coordinator.txns {
    if record.state == "open" &&
      record.timeout_ms > 0L &&
      now_ms - record.updated_ms >= record.timeout_ms {
      record.state = "aborted"
      record.reason = "timeout"
      record.updated_ms = now_ms
      changed = true
    }
  }
  changed
}

///|
fn txn_find_or_error(
  coordinator : TxnCoordinator,
  txn_id : String,
) -> Result[TxnRecord, TxnError] {
  match find_txn(coordinator, txn_id) {
    Some(record) => Ok(record)
    None => Err(TxnBad("unknown transaction '\{txn_id}'"))
  }
}

///|
/// Begins a transaction for the coordinator's current producer epoch. The
/// coordinator allocates txn_id and txn_epoch=0; the record is persisted before
/// the reply, so a returned txn_id is durable. `owner` is the C4 pipeline
/// identity used by recovery (`pipeline:<name>`); empty keeps the C2 shape.
pub fn txn_begin_owned(
  data_dir : String,
  producer_id : Int64,
  producer_epoch : Int32,
  timeout_ms : Int64,
  owner : String,
  now_ms : Int64,
  fence : () -> Result[Unit, String],
) -> Result[TxnRecord, TxnError] {
  if owner.length() > 160 {
    return Err(TxnBad("transaction owner is longer than 160 bytes"))
  }
  match txn_check_producer_epoch(data_dir, producer_id, producer_epoch) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let timeout = if timeout_ms == 0L {
    TXN_DEFAULT_TIMEOUT_MS
  } else if timeout_ms < 0L || timeout_ms > TXN_MAX_TIMEOUT_MS {
    return Err(
      TxnBad(
        "timeout_ms must be 0 (default \{TXN_DEFAULT_TIMEOUT_MS}) or between 1 and \{TXN_MAX_TIMEOUT_MS}",
      ),
    )
  } else {
    timeout_ms
  }
  let coordinator = match load_txn_coordinator(data_dir) {
    Ok(coordinator) => coordinator
    Err(e) => return Err(e)
  }
  let _ = sweep_expired_txns(coordinator, now_ms)
  let id = coordinator.next_id
  coordinator.next_id = id + 1L
  let record = TxnRecord::{
    txn_id: id.to_string(),
    producer_id,
    producer_epoch,
    txn_epoch: 0,
    state: "open",
    timeout_ms: timeout,
    created_ms: now_ms,
    updated_ms: now_ms,
    reason: "",
    partitions: [],
    owner,
    group: "",
    offsets: [],
  }
  coordinator.txns.push(record)
  match save_txn_coordinator(data_dir, coordinator, fence) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  Ok(record)
}

///|
pub fn txn_begin(
  data_dir : String,
  producer_id : Int64,
  producer_epoch : Int32,
  timeout_ms : Int64,
  now_ms : Int64,
  fence : () -> Result[Unit, String],
) -> Result[TxnRecord, TxnError] {
  txn_begin_owned(
    data_dir, producer_id, producer_epoch, timeout_ms, "", now_ms, fence,
  )
}

///|
/// Registers participant partitions for an open transaction. Adding the same
/// partition again is idempotent; a non-open transaction refuses new
/// participants; every participant must be a valid topic/partition pair.
pub fn txn_add_partitions(
  data_dir : String,
  txn_id : String,
  producer_id : Int64,
  producer_epoch : Int32,
  partitions : Array[TxnPartition],
  now_ms : Int64,
  fence : () -> Result[Unit, String],
) -> Result[TxnRecord, TxnError] {
  if partitions.length() == 0 {
    return Err(TxnBad("AddPartitions requires at least one topic/partition"))
  }
  let coordinator = match load_txn_coordinator(data_dir) {
    Ok(coordinator) => coordinator
    Err(e) => return Err(e)
  }
  let swept = sweep_expired_txns(coordinator, now_ms)
  let record = match txn_find_or_error(coordinator, txn_id) {
    Ok(record) => record
    Err(e) => return Err(e)
  }
  if record.producer_id != producer_id {
    return Err(
      TxnBad(
        "transaction '\{txn_id}' belongs to producer \{record.producer_id}, not \{producer_id}",
      ),
    )
  }
  if record.producer_epoch != producer_epoch {
    return Err(
      TxnSequence(
        "transaction '\{txn_id}' belongs to producer epoch \{record.producer_epoch}, not \{producer_epoch}",
      ),
    )
  }
  match txn_check_producer_epoch(data_dir, producer_id, producer_epoch) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  if record.state != "open" {
    return Err(
      TxnSequence(
        "transaction '\{txn_id}' is \{record.state}; AddPartitions requires an open transaction",
      ),
    )
  }
  let mut added = false
  for part in partitions {
    let mut exists = false
    for existing in record.partitions {
      if existing.topic == part.topic && existing.partition == part.partition {
        exists = true
      }
    }
    if !exists {
      if record.partitions.length() >= 64 {
        return Err(
          TxnBad(
            "transaction '\{txn_id}' already has 64 participant partitions",
          ),
        )
      }
      record.partitions.push(part)
      added = true
    }
  }
  let _ = swept
  match save_txn_coordinator(data_dir, coordinator, fence) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  Ok(record)
}

///|
fn txn_offsets_equal(a : Array[TxnOffset], b : Array[TxnOffset]) -> Bool {
  if a.length() != b.length() {
    return false
  }
  for x in a {
    let mut found = false
    for y in b {
      if x.group == y.group &&
        x.topic == y.topic &&
        x.partition == y.partition &&
        x.offset == y.offset {
        found = true
      }
    }
    if !found {
      return false
    }
  }
  true
}

///|
/// The highest committed next-offset the coordinator already holds for one
/// group/topic/partition, or 0 when none. T1 puts committed offsets in the
/// committed transaction records themselves; a commit that would move one
/// backwards is refused like a group regression.
fn committed_offset_max(
  coordinator : TxnCoordinator,
  group : String,
  topic : String,
  partition : Int32,
) -> Int64 {
  let mut best = 0L
  for record in coordinator.txns {
    if record.state == "committed" {
      for offset in record.offsets {
        if offset.group == group &&
          offset.topic == topic &&
          offset.partition == partition &&
          offset.offset > best {
          best = offset.offset
        }
      }
    }
  }
  best
}

///|
fn txn_commit_impl(
  data_dir : String,
  txn_id : String,
  producer_id : Int64,
  producer_epoch : Int32,
  group : String,
  offsets : Array[TxnOffset],
  now_ms : Int64,
  fence : () -> Result[Unit, String],
) -> Result[TxnRecord, TxnError] {
  if group.length() > 128 {
    return Err(TxnBad("transaction group is longer than 128 bytes"))
  }
  if offsets.length() > 0 {
    if group.length() == 0 {
      return Err(TxnBad("a transaction carrying offsets must name its group"))
    }
    if offsets.length() > 256 {
      return Err(TxnBad("a transaction may carry at most 256 offsets"))
    }
    for offset in offsets {
      if offset.group != group {
        return Err(
          TxnBad(
            "transaction offset belongs to group '\{offset.group}', not '\{group}'",
          ),
        )
      }
      if offset.topic.length() == 0 ||
        offset.partition < 0 ||
        offset.offset < 0L {
        return Err(TxnBad("transaction offset is not a valid group offset"))
      }
    }
    // Duplicate (group, topic, partition) would make the committed offset
    // ambiguous; the state parser enforces this too, so a hand-edited
    // document cannot slip past.
    for i = 0; i < offsets.length(); i = i + 1 {
      for j = i + 1; j < offsets.length(); j = j + 1 {
        if offsets[i].topic == offsets[j].topic &&
          offsets[i].partition == offsets[j].partition {
          return Err(TxnBad("transaction carries duplicate committed offsets"))
        }
      }
    }
  }
  let coordinator = match load_txn_coordinator(data_dir) {
    Ok(coordinator) => coordinator
    Err(e) => return Err(e)
  }
  let swept = sweep_expired_txns(coordinator, now_ms)
  let record = match txn_find_or_error(coordinator, txn_id) {
    Ok(record) => record
    Err(e) => return Err(e)
  }
  if record.producer_id != producer_id {
    return Err(
      TxnBad(
        "transaction '\{txn_id}' belongs to producer \{record.producer_id}, not \{producer_id}",
      ),
    )
  }
  if record.producer_epoch != producer_epoch {
    return Err(
      TxnSequence(
        "transaction '\{txn_id}' belongs to producer epoch \{record.producer_epoch}, not \{producer_epoch}",
      ),
    )
  }
  match txn_check_producer_epoch(data_dir, producer_id, producer_epoch) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  if record.state == "committed" {
    // Idempotent repeat: the decision is durable. A retry may carry the same
    // offsets (the pipeline's recovery retry does); different offsets or a
    // different group are a client bug and refused rather than silently
    // ignored.
    if offsets.length() > 0 && !txn_offsets_equal(record.offsets, offsets) {
      return Err(
        TxnSequence(
          "transaction '\{txn_id}' is already committed with different offsets",
        ),
      )
    }
    if group.length() > 0 && record.group.length() > 0 && record.group != group {
      return Err(
        TxnSequence(
          "transaction '\{txn_id}' is already committed for group '\{record.group}'",
        ),
      )
    }
    if swept {
      match save_txn_coordinator(data_dir, coordinator, fence) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
    }
    return Ok(record)
  }
  if record.state == "aborted" {
    if swept {
      match save_txn_coordinator(data_dir, coordinator, fence) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
    }
    let why = if record.reason.length() > 0 { record.reason } else { "aborted" }
    return Err(
      TxnSequence("transaction '\{txn_id}' is aborted (\{why}); commit refused"),
    )
  }
  // Open, not expired (sweep would have aborted it above).
  if record.partitions.length() == 0 && offsets.length() == 0 {
    return Err(
      TxnBad(
        "transaction '\{txn_id}' has no participant partitions; call AddPartitions before commit",
      ),
    )
  }
  // T1 monotonicity: a committed group offset never goes backwards.
  for offset in offsets {
    let previous = committed_offset_max(
      coordinator,
      offset.group,
      offset.topic,
      offset.partition,
    )
    if offset.offset < previous {
      return Err(
        TxnSequence(
          "group \{offset.group} \{offset.topic}[\{offset.partition}] is committed at \{previous}; \{offset.offset} would go backwards",
        ),
      )
    }
  }
  if group.length() > 0 {
    record.group = group
  }
  if offsets.length() > 0 {
    record.offsets = offsets
  }
  record.state = "committed"
  record.reason = ""
  record.updated_ms = now_ms
  match save_txn_coordinator(data_dir, coordinator, fence) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  Ok(record)
}

///|
/// The commit path: durable decision first (Committed in transactions.json),
/// then the caller writes commit markers to the participant leaders. A repeat
/// commit of a committed transaction is idempotent and returns the same record;
/// an aborted/timed-out transaction can never be committed; a fenced producer
/// epoch cannot commit.
pub fn txn_commit(
  data_dir : String,
  txn_id : String,
  producer_id : Int64,
  producer_epoch : Int32,
  now_ms : Int64,
  fence : () -> Result[Unit, String],
) -> Result[TxnRecord, TxnError] {
  txn_commit_impl(
    data_dir,
    txn_id,
    producer_id,
    producer_epoch,
    "",
    [],
    now_ms,
    fence,
  )
}

///|
/// C4 commit: the durable decision also records the transaction's group
/// committed offsets (T1). Markers are still written afterwards by the caller;
/// the offsets become visible to `txn_offsets_for_group` only once the
/// transaction record says committed.
pub fn txn_commit_with_offsets(
  data_dir : String,
  txn_id : String,
  producer_id : Int64,
  producer_epoch : Int32,
  group : String,
  offsets : Array[TxnOffset],
  now_ms : Int64,
  fence : () -> Result[Unit, String],
) -> Result[TxnRecord, TxnError] {
  txn_commit_impl(
    data_dir, txn_id, producer_id, producer_epoch, group, offsets, now_ms, fence,
  )
}

///|
/// The abort path: durable Aborted decision first, then the caller writes abort
/// markers. Repeating an abort of an aborted transaction is idempotent; a
/// committed transaction can never be aborted; a fenced producer epoch cannot
/// abort. A timed-out open transaction is already aborted by the sweep and this
/// returns that record.
pub fn txn_abort(
  data_dir : String,
  txn_id : String,
  producer_id : Int64,
  producer_epoch : Int32,
  now_ms : Int64,
  fence : () -> Result[Unit, String],
) -> Result[TxnRecord, TxnError] {
  let coordinator = match load_txn_coordinator(data_dir) {
    Ok(coordinator) => coordinator
    Err(e) => return Err(e)
  }
  let swept = sweep_expired_txns(coordinator, now_ms)
  let record = match txn_find_or_error(coordinator, txn_id) {
    Ok(record) => record
    Err(e) => return Err(e)
  }
  if record.producer_id != producer_id {
    return Err(
      TxnBad(
        "transaction '\{txn_id}' belongs to producer \{record.producer_id}, not \{producer_id}",
      ),
    )
  }
  if record.producer_epoch != producer_epoch {
    return Err(
      TxnSequence(
        "transaction '\{txn_id}' belongs to producer epoch \{record.producer_epoch}, not \{producer_epoch}",
      ),
    )
  }
  match txn_check_producer_epoch(data_dir, producer_id, producer_epoch) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  if record.state == "aborted" {
    if swept {
      match save_txn_coordinator(data_dir, coordinator, fence) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
    }
    return Ok(record)
  }
  if record.state == "committed" {
    if swept {
      match save_txn_coordinator(data_dir, coordinator, fence) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
    }
    return Err(
      TxnSequence("transaction '\{txn_id}' is already committed; abort refused"),
    )
  }
  record.state = "aborted"
  record.reason = "explicit"
  record.updated_ms = now_ms
  match save_txn_coordinator(data_dir, coordinator, fence) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  Ok(record)
}

///|
/// Reads a transaction's state, observing (and persisting) a timeout abort.
/// Status is read-mostly but may persist one transition, so it takes the same
/// active-lease fence as the mutating commands.
pub fn txn_status(
  data_dir : String,
  txn_id : String,
  now_ms : Int64,
  fence : () -> Result[Unit, String],
) -> Result[TxnRecord, TxnError] {
  let coordinator = match load_txn_coordinator(data_dir) {
    Ok(coordinator) => coordinator
    Err(e) => return Err(e)
  }
  let swept = sweep_expired_txns(coordinator, now_ms)
  let record = match txn_find_or_error(coordinator, txn_id) {
    Ok(record) => record
    Err(e) => return Err(e)
  }
  if swept {
    match save_txn_coordinator(data_dir, coordinator, fence) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  Ok(record)
}

///|
/// Lists the transactions belonging to one C4 owner (or all when `owner` is
/// empty), optionally filtered by state. Timeouts are observed and persisted
/// like STATUS, so a recovery reader sees stale open transactions as aborted.
pub fn txn_list_owned(
  data_dir : String,
  owner : String,
  state_filter : String,
  now_ms : Int64,
  fence : () -> Result[Unit, String],
) -> Result[Array[TxnRecord], TxnError] {
  match state_filter {
    "" | "all" | "open" | "committed" | "aborted" => ()
    _ =>
      return Err(TxnBad("state filter must be all, open, committed or aborted"))
  }
  let coordinator = match load_txn_coordinator(data_dir) {
    Ok(coordinator) => coordinator
    Err(e) => return Err(e)
  }
  let swept = sweep_expired_txns(coordinator, now_ms)
  if swept {
    match save_txn_coordinator(data_dir, coordinator, fence) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  let out : Array[TxnRecord] = []
  for record in coordinator.txns {
    if owner.length() == 0 || record.owner == owner {
      if state_filter == "" ||
        state_filter == "all" ||
        record.state == state_filter {
        out.push(record)
      }
    }
  }
  Ok(out)
}

///|
/// The committed next-offset per (topic, partition) for one group, read from
/// the coordinator's committed transactions (offset T1). The maximum across
/// committed transactions wins, so the answer is monotonic even though every
/// transaction records its own offsets; only committed transactions are
/// visible, never open or aborted ones.
pub fn txn_offsets_for_group(
  data_dir : String,
  group : String,
  now_ms : Int64,
  fence : () -> Result[Unit, String],
) -> Result[Array[TxnOffset], TxnError] {
  if group.length() == 0 || group.length() > 128 {
    return Err(TxnBad("group must be 1..128 characters"))
  }
  let coordinator = match load_txn_coordinator(data_dir) {
    Ok(coordinator) => coordinator
    Err(e) => return Err(e)
  }
  let swept = sweep_expired_txns(coordinator, now_ms)
  if swept {
    match save_txn_coordinator(data_dir, coordinator, fence) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  let collected : Array[TxnOffset] = []
  for record in coordinator.txns {
    if record.state == "committed" {
      for offset in record.offsets {
        if offset.group == group {
          let mut replaced = false
          for i = 0; i < collected.length(); i = i + 1 {
            let seen = collected[i]
            if seen.topic == offset.topic && seen.partition == offset.partition {
              if offset.offset > seen.offset {
                collected[i] = offset
              }
              replaced = true
            }
          }
          if !replaced {
            collected.push(offset)
          }
        }
      }
    }
  }
  // deterministic order: topic, then partition
  let out : Array[TxnOffset] = []
  while collected.length() > 0 {
    let mut best = 0
    for i = 1; i < collected.length(); i = i + 1 {
      let a = collected[i]
      let b = collected[best]
      if a.topic < b.topic || (a.topic == b.topic && a.partition < b.partition) {
        best = i
      }
    }
    out.push(collected[best])
    let _ = collected.remove(best)
  }
  Ok(out)
}
