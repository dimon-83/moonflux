// SPDX-License-Identifier: Apache-2.0
// C2 transaction command payloads and replies. One shared, strict JSON codec
// for every host (standalone `serve`, SC, data node) so the probe, the CLI-facing
// hosts and the persisted state agree on field names and refusals. Unknown
// fields are rejected at the request boundary: a typo must fail loudly, not sit
// dormant.

///|
fn txn_json_bytes(json : Json) -> Bytes {
  let text = json.stringify(indent=0)
  @utf8.encode(text[0:text.length()])
}

///|
fn txn_payload_object(
  payload : Bytes,
) -> Result[Map[String, Json], (Int32, String)] {
  let text = @utf8.decode_lossy(payload[0:payload.length()])
  let json = @json.parse(text[0:text.length()]) catch {
    e =>
      return Err(
        (@client.ERR_BAD_PAYLOAD, "transaction request is not valid JSON: \{e}"),
      )
  }
  match json {
    Object(obj) => Ok(obj)
    _ =>
      Err(
        (@client.ERR_BAD_PAYLOAD, "transaction request must be a JSON object"),
      )
  }
}

///|
fn txn_only_keys(
  obj : Map[String, Json],
  allowed : Array[String],
) -> Result[Unit, (Int32, String)] {
  for key, _ in obj {
    if !allowed.contains(key) {
      return Err(
        (
          @client.ERR_BAD_PAYLOAD,
          "transaction request has unknown field '\{key}'",
        ),
      )
    }
  }
  Ok(())
}

///|
fn txn_req_string(
  obj : Map[String, Json],
  key : String,
) -> Result[String, (Int32, String)] {
  match obj.get(key) {
    Some(String(text)) => Ok(text)
    Some(_) =>
      Err(
        (@client.ERR_BAD_PAYLOAD, "transaction field '\{key}' must be a string"),
      )
    None =>
      Err((@client.ERR_BAD_PAYLOAD, "transaction request is missing '\{key}'"))
  }
}

///|
fn txn_req_txn_id(obj : Map[String, Json]) -> Result[String, (Int32, String)] {
  let txn_id = match txn_req_string(obj, "txn_id") {
    Ok(txn_id) => txn_id
    Err(e) => return Err(e)
  }
  if txn_id.length() == 0 || txn_id.length() > 256 {
    return Err(
      (@client.ERR_BAD_PAYLOAD, "transaction txn_id must be 1..256 bytes"),
    )
  }
  Ok(txn_id)
}

///|
fn txn_req_i64(
  obj : Map[String, Json],
  key : String,
) -> Result[Int64, (Int32, String)] {
  match obj.get(key) {
    Some(Number(n, ..)) =>
      if n.is_finite() && n.to_int64().to_double() == n {
        Ok(n.to_int64())
      } else {
        Err(
          (
            @client.ERR_BAD_PAYLOAD,
            "transaction field '\{key}' must be an integer",
          ),
        )
      }
    Some(_) =>
      Err(
        (@client.ERR_BAD_PAYLOAD, "transaction field '\{key}' must be a number"),
      )
    None =>
      Err((@client.ERR_BAD_PAYLOAD, "transaction request is missing '\{key}'"))
  }
}

///|
fn txn_req_i32(
  obj : Map[String, Json],
  key : String,
) -> Result[Int32, (Int32, String)] {
  match obj.get(key) {
    Some(Number(n, ..)) =>
      if n.is_finite() && n.to_int().to_double() == n {
        Ok(n.to_int())
      } else {
        Err(
          (
            @client.ERR_BAD_PAYLOAD,
            "transaction field '\{key}' must be a 32-bit integer",
          ),
        )
      }
    Some(_) =>
      Err(
        (@client.ERR_BAD_PAYLOAD, "transaction field '\{key}' must be a number"),
      )
    None =>
      Err((@client.ERR_BAD_PAYLOAD, "transaction request is missing '\{key}'"))
  }
}

///|
fn txn_req_partitions(
  obj : Map[String, Json],
) -> Result[Array[TxnPartition], (Int32, String)] {
  let items = match obj.get("partitions") {
    Some(Array(items)) => items
    Some(_) =>
      return Err(
        (
          @client.ERR_BAD_PAYLOAD,
          "transaction field 'partitions' must be an array",
        ),
      )
    None =>
      return Err(
        (@client.ERR_BAD_PAYLOAD, "transaction request is missing 'partitions'"),
      )
  }
  let out : Array[TxnPartition] = []
  for item in items {
    // reuse the coordinator's strict partition parser so wire and state
    // accept exactly the same pair shape
    let part = match item {
      Object(part_obj) => {
        for key, _ in part_obj {
          if key != "topic" && key != "partition" {
            return Err(
              (
                @client.ERR_BAD_PAYLOAD,
                "transaction partition has unknown field '\{key}'",
              ),
            )
          }
        }
        match txn_partition_from_json(item) {
          Ok(part) => part
          Err(TxnBad(msg)) => return Err((@client.ERR_BAD_PAYLOAD, msg))
          Err(_) =>
            return Err(
              (@client.ERR_BAD_PAYLOAD, "transaction partition is invalid"),
            )
        }
      }
      _ =>
        return Err(
          (@client.ERR_BAD_PAYLOAD, "transaction partition must be an object"),
        )
    }
    out.push(part)
  }
  Ok(out)
}

///|
/// `{producer_id, producer_epoch, timeout_ms?}`.
pub fn parse_txn_begin_request(
  payload : Bytes,
) -> Result[(Int64, Int32, Int64), (Int32, String)] {
  let obj = match txn_payload_object(payload) {
    Ok(obj) => obj
    Err(e) => return Err(e)
  }
  match txn_only_keys(obj, ["producer_id", "producer_epoch", "timeout_ms"]) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let producer_id = match txn_req_i64(obj, "producer_id") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let producer_epoch = match txn_req_i32(obj, "producer_epoch") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let timeout_ms = match obj.get("timeout_ms") {
    None => 0L
    Some(_) =>
      match txn_req_i64(obj, "timeout_ms") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
  }
  Ok((producer_id, producer_epoch, timeout_ms))
}

///|
/// `{txn_id, producer_id, producer_epoch, partitions:[{topic,partition}]}`.
pub fn parse_txn_add_partitions_request(
  payload : Bytes,
) -> Result[(String, Int64, Int32, Array[TxnPartition]), (Int32, String)] {
  let obj = match txn_payload_object(payload) {
    Ok(obj) => obj
    Err(e) => return Err(e)
  }
  match
    txn_only_keys(obj, ["txn_id", "producer_id", "producer_epoch", "partitions"]) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let txn_id = match txn_req_txn_id(obj) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let producer_id = match txn_req_i64(obj, "producer_id") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let producer_epoch = match txn_req_i32(obj, "producer_epoch") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let partitions = match txn_req_partitions(obj) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  Ok((txn_id, producer_id, producer_epoch, partitions))
}

///|
/// `{txn_id, producer_id, producer_epoch}` for commit/abort.
pub fn parse_txn_decide_request(
  payload : Bytes,
) -> Result[(String, Int64, Int32), (Int32, String)] {
  let obj = match txn_payload_object(payload) {
    Ok(obj) => obj
    Err(e) => return Err(e)
  }
  match txn_only_keys(obj, ["txn_id", "producer_id", "producer_epoch"]) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let txn_id = match txn_req_txn_id(obj) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let producer_id = match txn_req_i64(obj, "producer_id") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let producer_epoch = match txn_req_i32(obj, "producer_epoch") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  Ok((txn_id, producer_id, producer_epoch))
}

///|
/// `{txn_id}` for STATUS.
pub fn parse_txn_status_request(
  payload : Bytes,
) -> Result[String, (Int32, String)] {
  let obj = match txn_payload_object(payload) {
    Ok(obj) => obj
    Err(e) => return Err(e)
  }
  match txn_only_keys(obj, ["txn_id"]) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  txn_req_txn_id(obj)
}

///|
/// `{topic, partition, txn_id, kind:"commit"|"abort"}` for MARKER.
pub fn parse_txn_marker_request(
  payload : Bytes,
) -> Result[(String, Int32, String, Bool), (Int32, String)] {
  let obj = match txn_payload_object(payload) {
    Ok(obj) => obj
    Err(e) => return Err(e)
  }
  match txn_only_keys(obj, ["topic", "partition", "txn_id", "kind"]) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let topic = match txn_req_string(obj, "topic") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if !@spec.valid_topic_name(topic) {
    return Err((@client.ERR_BAD_PAYLOAD, "invalid topic name '\{topic}'"))
  }
  let partition = match txn_req_i32(obj, "partition") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if partition < 0 {
    return Err(
      (@client.ERR_BAD_PAYLOAD, "partition must be a non-negative integer"),
    )
  }
  let txn_id = match txn_req_txn_id(obj) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let kind = match txn_req_string(obj, "kind") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let commit = match kind {
    "commit" => true
    "abort" => false
    _ =>
      return Err(
        (@client.ERR_BAD_PAYLOAD, "marker kind must be 'commit' or 'abort'"),
      )
  }
  Ok((topic, partition, txn_id, commit))
}

///|
/// `{topic, partition}` for LOG_STATE.
pub fn parse_txn_log_state_request(
  payload : Bytes,
) -> Result[(String, Int32), (Int32, String)] {
  let obj = match txn_payload_object(payload) {
    Ok(obj) => obj
    Err(e) => return Err(e)
  }
  match txn_only_keys(obj, ["topic", "partition"]) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let topic = match txn_req_string(obj, "topic") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if !@spec.valid_topic_name(topic) {
    return Err((@client.ERR_BAD_PAYLOAD, "invalid topic name '\{topic}'"))
  }
  let partition = match txn_req_i32(obj, "partition") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if partition < 0 {
    return Err(
      (@client.ERR_BAD_PAYLOAD, "partition must be a non-negative integer"),
    )
  }
  Ok((topic, partition))
}

///|
/// Maps a named coordinator failure onto the stable wire code.
pub fn txn_error_reply(error : TxnError) -> (Int32, String) {
  match error {
    TxnBad(msg) => (@client.ERR_BAD_PAYLOAD, msg)
    TxnSequence(msg) => (@client.ERR_SEQUENCE, msg)
    TxnStorage(msg) => (@client.ERR_STORAGE, msg)
  }
}

///|
/// The shared `CMD_TXN_STATUS` request body: also used by a data node when it
/// asks the coordinator for a transaction's durable decision.
pub fn txn_status_request_bytes(txn_id : String) -> Bytes {
  let obj : Map[String, Json] = {}
  obj["txn_id"] = Json::string(txn_id)
  txn_json_bytes(Json::object(obj))
}

///|
/// Parses a coordinator `CMD_TXN_STATUS` reply (the transaction record).
pub fn parse_txn_record_reply(
  payload : Bytes,
) -> Result[TxnRecord, (Int32, String)] {
  let text = @utf8.decode_lossy(payload[0:payload.length()])
  let json = @json.parse(text[0:text.length()]) catch {
    e =>
      return Err(
        (@client.ERR_STORAGE, "transaction reply is not valid JSON: \{e}"),
      )
  }
  match txn_record_from_json(json) {
    Ok(record) => Ok(record)
    Err(TxnBad(msg)) =>
      Err((@client.ERR_STORAGE, "transaction reply is invalid: \{msg}"))
    Err(e) => {
      let (code, msg) = txn_error_reply(e)
      Err((code, msg))
    }
  }
}

///|
pub fn txn_record_reply(record : TxnRecord) -> Bytes {
  txn_json_bytes(txn_record_json(record))
}

///|
/// `{txn_id, kind, offset}` for a written (or already present) marker.
pub fn txn_marker_reply(
  txn_id : String,
  commit : Bool,
  offset : Int64,
) -> Bytes {
  let obj : Map[String, Json] = {}
  obj["txn_id"] = Json::string(txn_id)
  obj["kind"] = Json::string(if commit { "commit" } else { "abort" })
  obj["offset"] = Json::number(offset.to_double())
  txn_json_bytes(Json::object(obj))
}

///|
/// The full C2 transaction view of one partition, as JSON.
pub fn txn_log_state_reply(
  topic : String,
  partition : Int32,
  state : @log.TxnLogState,
) -> Bytes {
  let root : Map[String, Json] = {}
  root["topic"] = Json::string(topic)
  root["partition"] = Json::number(partition.to_double())
  root["leo"] = Json::number(state.leo.to_double())
  root["lso"] = Json::number(state.lso.to_double())
  let markers : Array[Json] = []
  for marker in state.markers {
    let m : Map[String, Json] = {}
    let bytes = marker.txn_id
    m["txn_id"] = Json::string(@utf8.decode_lossy(bytes[0:bytes.length()]))
    m["kind"] = Json::string(if marker.commit { "commit" } else { "abort" })
    m["offset"] = Json::number(marker.offset.to_double())
    markers.push(Json::object(m))
  }
  root["markers"] = Json::array(markers)
  let open : Array[Json] = []
  for entry in state.open {
    let e : Map[String, Json] = {}
    let bytes = entry.txn_id
    e["txn_id"] = Json::string(@utf8.decode_lossy(bytes[0:bytes.length()]))
    e["first_offset"] = Json::number(entry.first_offset.to_double())
    e["last_offset"] = Json::number(entry.last_offset.to_double())
    e["producer_id"] = Json::number(entry.producer_id.to_double())
    e["producer_epoch"] = Json::number(entry.producer_epoch.to_double())
    open.push(Json::object(e))
  }
  root["open"] = Json::array(open)
  txn_json_bytes(Json::object(root))
}

///|
/// Decodes the `txn_id` bytes of an MFB v2 transactional batch. The coordinator
/// allocates decimal ids, so the bytes are UTF-8 text; invalid UTF-8, empty
/// ids and ids longer than 256 bytes are refused by name.
pub fn txn_id_from_bytes(bytes : Bytes) -> Result[String, (Int32, String)] {
  let len = bytes.length()
  if len == 0 || len > 256 {
    return Err(
      (
        @client.ERR_BAD_PAYLOAD,
        "transactional batch txn_id must be 1..256 bytes",
      ),
    )
  }
  let text = @utf8.decode(bytes[0:len]) catch {
    _ =>
      return Err(
        (
          @client.ERR_BAD_PAYLOAD,
          "transactional batch txn_id is not valid UTF-8",
        ),
      )
  }
  Ok(text)
}

///|
fn txn_has_participant(
  record : TxnRecord,
  topic : String,
  partition : Int32,
) -> Bool {
  for part in record.partitions {
    if part.topic == topic && part.partition == partition {
      return true
    }
  }
  false
}

///|
/// The leader-side check for a transactional data batch: the transaction must
/// be open, belong to the batch's producer identity and epoch, and list this
/// topic/partition as a participant (AddPartitions before any write). This is
/// the decision the coordinator persists; the partition log's own producer
/// state machine still enforces epoch/sequence independently.
pub fn txn_validate_data(
  record : TxnRecord,
  txn_id : String,
  producer_id : Int64,
  producer_epoch : Int32,
  topic : String,
  partition : Int32,
) -> Result[Unit, (Int32, String)] {
  if record.producer_id != producer_id {
    return Err(
      (
        @client.ERR_BAD_PAYLOAD,
        "transaction '\{txn_id}' belongs to producer \{record.producer_id}, not \{producer_id}",
      ),
    )
  }
  if record.producer_epoch != producer_epoch {
    return Err(
      (
        @client.ERR_SEQUENCE,
        "transaction '\{txn_id}' belongs to producer epoch \{record.producer_epoch}, not \{producer_epoch}",
      ),
    )
  }
  if record.state == "committed" || record.state == "aborted" {
    return Err(
      (
        @client.ERR_SEQUENCE,
        "transaction '\{txn_id}' is \{record.state}; transactional data is accepted only while it is open",
      ),
    )
  }
  if !txn_has_participant(record, topic, partition) {
    return Err(
      (
        @client.ERR_BAD_PAYLOAD,
        "transaction '\{txn_id}' does not list \{topic}[\{partition}] as a participant; call AddPartitions before writing transactional data",
      ),
    )
  }
  Ok(())
}

///|
/// The leader-side check for a transaction marker: a marker exists only for a
/// durable coordinator decision, of the matching kind, and only on a listed
/// participant partition. An open transaction has no marker; a marker that
/// disagrees with the decision is refused; a partition the transaction never
/// joined has no marker to carry.
pub fn txn_validate_marker(
  record : TxnRecord,
  txn_id : String,
  topic : String,
  partition : Int32,
  commit : Bool,
) -> Result[Unit, (Int32, String)] {
  if !txn_has_participant(record, topic, partition) {
    return Err(
      (
        @client.ERR_BAD_PAYLOAD,
        "transaction '\{txn_id}' does not list \{topic}[\{partition}] as a participant; marker refused",
      ),
    )
  }
  let kind = if commit { "commit" } else { "abort" }
  if record.state == "open" {
    return Err(
      (
        @client.ERR_SEQUENCE,
        "transaction '\{txn_id}' is open; a \{kind} marker requires a durable coordinator decision first",
      ),
    )
  }
  if commit && record.state != "committed" {
    return Err(
      (
        @client.ERR_SEQUENCE,
        "transaction '\{txn_id}' is \{record.state}; commit marker refused",
      ),
    )
  }
  if !commit && record.state != "aborted" {
    return Err(
      (
        @client.ERR_SEQUENCE,
        "transaction '\{txn_id}' is \{record.state}; abort marker refused",
      ),
    )
  }
  Ok(())
}

///|
/// Appends one commit/abort marker to an opened partition log and maps the
/// log's named refusals onto wire codes. A repeated marker of the same kind is
/// idempotent in the log and returns the original offset.
pub fn txn_append_marker(
  log : @log.SegmentedLog,
  txn_id : String,
  commit : Bool,
) -> Result[Int64, (Int32, String)] {
  match log.append_txn_marker(@utf8.encode(txn_id[0:txn_id.length()]), commit) {
    Ok(offset) => Ok(offset)
    Err(@log.Invalid(msg)) =>
      Err((@client.ERR_BAD_PAYLOAD, "marker refused: \{msg}"))
    Err(@log.StorageFailure(msg)) =>
      Err((@client.ERR_STORAGE, "marker append: \{msg}"))
    Err(other) => Err(producer_refusal(other))
  }
}

///|
/// Reads the C2 transaction view of an opened partition log and encodes it.
pub fn txn_log_state_bytes(
  log : @log.SegmentedLog,
  topic : String,
  partition : Int32,
) -> Result[Bytes, (Int32, String)] {
  match log.txn_log_state() {
    Ok(state) => Ok(txn_log_state_reply(topic, partition, state))
    Err(e) => Err((@client.ERR_STORAGE, "transaction log state: \{e}"))
  }
}
