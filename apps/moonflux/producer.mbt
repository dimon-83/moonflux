// SPDX-License-Identifier: Apache-2.0
// C1 producer identity registry: the coordinator (`serve` standalone, or
// `sc` in a cluster) allocates a monotonic producer_id and bumps a
// producer's epoch when it re-initializes. The registry is a small
// JSON document written atomically (temp + fsync + rename) so a crash
// cannot yield a half-written identity table.
//
// Every allocation re-reads the file instead of trusting a startup
// snapshot: an SC-HA standby that takes over must see the epoch an
// active may just have issued, and the file is the only shared truth.

///|
#derive(Debug, Eq)
pub(all) struct ProducerAllocation {
  producer_id : Int64
  producer_epoch : Int32
}

///|
#derive(Debug, Eq)
struct ProducerEntry {
  id : Int64
  mut epoch : Int32
}

///|
#derive(Debug, Eq)
struct ProducerRegistry {
  mut next_id : Int64
  entries : Array[ProducerEntry]
}

///|
fn producer_registry_path(data_dir : String) -> String {
  "\{data_dir}/producers.json"
}

///|
/// Loads the registry. A missing file is an empty registry; a corrupt
/// or inconsistent file is an error, never silently reset — a reset
/// would reuse producer ids and invalidate epoch fencing.
fn load_producer_registry(
  data_dir : String,
) -> Result[ProducerRegistry, String] {
  let path = producer_registry_path(data_dir)
  match @fs.exists(path) {
    Ok(false) => return Ok(ProducerRegistry::{ next_id: 1L, entries: [], })
    Ok(true) => ()
    Err(e) => return Err("stat \{path}: \{e}")
  }
  let bytes = match @fs.read_file(path) {
    Ok(bytes) => bytes
    Err(e) => return Err("read \{path}: \{e}")
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  let json = @json.parse(text[0:text.length()]) catch {
    e => return Err("corrupt \{path}: \{e}")
  }
  let obj = match json {
    Object(obj) => obj
    _ => return Err("corrupt \{path}: must be a JSON object")
  }
  let next_id = match obj.get("next_id") {
    Some(Number(n)) => n.to_int64()
    _ => return Err("corrupt \{path}: missing next_id")
  }
  if next_id < 1L {
    return Err("corrupt \{path}: next_id must be positive")
  }
  let entries : Array[ProducerEntry] = []
  match obj.get("producers") {
    Some(Array(items)) =>
      for item in items {
        let id = match item.value("id") {
          Some(Number(n)) => n.to_int64()
          _ => return Err("corrupt \{path}: a producer has no numeric id")
        }
        let epoch = match item.value("epoch") {
          Some(Number(n)) => n.to_int()
          _ =>
            return Err("corrupt \{path}: producer \{id} has no numeric epoch")
        }
        if id <= 0L {
          return Err("corrupt \{path}: producer id must be positive")
        }
        if epoch < 0 {
          return Err(
            "corrupt \{path}: producer \{id} epoch must be non-negative",
          )
        }
        if id >= next_id {
          return Err(
            "corrupt \{path}: producer \{id} is not below next_id \{next_id}",
          )
        }
        for existing in entries {
          if existing.id == id {
            return Err("corrupt \{path}: duplicate producer id \{id}")
          }
        }
        entries.push(ProducerEntry::{ id, epoch, })
      }
    Some(_) => return Err("corrupt \{path}: producers must be an array")
    None => return Err("corrupt \{path}: missing producers")
  }
  Ok(ProducerRegistry::{ next_id, entries, })
}

///|
fn save_producer_registry(
  data_dir : String,
  registry : ProducerRegistry,
) -> Result[Unit, String] {
  let items : Array[Json] = []
  for entry in registry.entries {
    let doc : Map[String, Json] = {}
    doc["id"] = Json::number(entry.id.to_double())
    doc["epoch"] = Json::number(entry.epoch.to_double())
    items.push(Json::object(doc))
  }
  let root : Map[String, Json] = {}
  root["next_id"] = Json::number(registry.next_id.to_double())
  root["producers"] = Json::array(items)
  let text = Json::object(root).stringify(indent=2)
  let path = producer_registry_path(data_dir)
  let tmp = "\{path}.tmp"
  match @fs.mkdirs(data_dir) {
    Ok(_) => ()
    Err(e) => return Err("mkdir \{data_dir}: \{e}")
  }
  // write_file flushes (fsync on the adapter) before we rename; a
  // rename without the flush could publish a name whose bytes are not
  // durable yet.
  match @fs.write_file(tmp, @utf8.encode(text[0:text.length()])) {
    Ok(_) => ()
    Err(e) => return Err("write \{tmp}: \{e}")
  }
  match @fs.rename(tmp, path) {
    Ok(_) => Ok(())
    Err(e) => Err("rename \{tmp} -> \{path}: \{e}")
  }
}

///|
/// Allocates a new identity (`requested_id < 0`) or bumps the epoch of
/// an existing one. `fence` is checked immediately before the durable
/// write so a control plane that lost its active lease cannot publish a
/// new epoch; for standalone `serve` it is always `Ok(())`.
pub fn allocate_producer_identity(
  data_dir : String,
  requested_id : Int64,
  fence : () -> Result[Unit, String],
) -> Result[ProducerAllocation, String] {
  let registry = match load_producer_registry(data_dir) {
    Ok(registry) => registry
    Err(e) => return Err(e)
  }
  let allocation = if requested_id < 0L {
    let id = registry.next_id
    registry.next_id = id + 1L
    registry.entries.push(ProducerEntry::{ id, epoch: 0, })
    ProducerAllocation::{ producer_id: id, producer_epoch: 0, }
  } else {
    let mut found : ProducerEntry? = None
    for entry in registry.entries {
      if entry.id == requested_id {
        found = Some(entry)
      }
    }
    match found {
      None =>
        return Err(
          "unknown producer_id \{requested_id}; initialize with -1 to allocate a new producer",
        )
      Some(entry) => {
        if entry.epoch >= 2147483647 {
          return Err(
            "producer \{requested_id} epoch is exhausted; allocate a new producer",
          )
        }
        entry.epoch += 1
        ProducerAllocation::{
          producer_id: entry.id,
          producer_epoch: entry.epoch,
        }
      }
    }
  }
  match fence() {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  match save_producer_registry(data_dir, registry) {
    Ok(_) => Ok(allocation)
    Err(e) => Err(e)
  }
}

///|
/// The coordinator's current epoch for a producer, or `None` when the
/// id was never issued. Used by standalone `serve` on the produce path
/// to fence an old epoch immediately after a re-initialization, rather
/// than waiting for the first batch of the new epoch to reach the
/// partition log.
pub fn current_producer_epoch(
  data_dir : String,
  producer_id : Int64,
) -> Result[Int32?, String] {
  let registry = match load_producer_registry(data_dir) {
    Ok(registry) => registry
    Err(e) => return Err(e)
  }
  for entry in registry.entries {
    if entry.id == producer_id {
      return Ok(Some(entry.epoch))
    }
  }
  Ok(None)
}
