// SPDX-License-Identifier: Apache-2.0
// state: offline state-topic migration between declared partition layouts.
//
// A state topic's partition count is fixed when it is declared and the view
// replays every partition. Changing the layout therefore needs a new topic and
// a deterministic copy: this command takes the latest live value of every key
// (the same view a pipeline would rebuild), routes each key by the layout
// rules of a new topic with more or fewer partitions, and writes the host
// metadata shard last. It is offline: stop writers and point the pipeline at
// the new topic afterwards. It never rebalances in place and never rehashes an
// existing key.

///|
/// `moonflux state migrate --from-topic A --to-topic B --remote SC [--dry-run]`
fn cmd_state(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("state: missing verb (migrate)")
  }
  let verb = argv[0]
  let rest = if argv.length() > 1 {
    argv[1:argv.length()].to_owned()
  } else {
    []
  }
  match verb {
    "migrate" => state_migrate(rest)
    _ => fail("state: unknown verb '\{verb}' (known: migrate)")
  }
}

///|
/// Refuses a destination that already has records on any partition. An empty
/// view is not enough: tombstones are records too, and overwriting a target
/// that was lived in would silently merge two histories.
fn state_require_empty_destination(
  sc : String,
  topic : String,
  link : PeerLink,
) -> Result[Unit, String] {
  let partitions = match state_topic_partitions(sc, topic, link) {
    Ok(n) => n
    Err(e) => return Err("destination \{e}")
  }
  for partition in 0..<partitions {
    let leader = match leader_address(sc, topic, partition, link) {
      Ok(leader) => leader
      Err(e) =>
        return Err(
          "destination state topic \{topic}[\{partition}] is not ready: \{e}",
        )
    }
    if leader.length() == 0 {
      return Err(
        "destination state topic \{topic}[\{partition}] has no leader yet; declare the topic and give it a data node first",
      )
    }
    let payload = match
      control_call_secure(
        leader,
        @client.CMD_OFFSET_INFO,
        @client.encode_partition_ref(@client.PartitionRef::{ topic, partition, }),
        link,
      ) {
      Ok(payload) => payload
      Err(e) =>
        return Err(
          "destination state topic \{topic}[\{partition}] is not ready: \{e}",
        )
    }
    let (_, leo) = match @client.decode_offset_info(payload) {
      Ok(info) => info
      Err(e) => return Err("destination state topic \{topic}: \{e}")
    }
    if leo > 0L {
      return Err(
        "destination state topic \{topic} is not empty: partition \{partition} has log end \{leo}; create a fresh topic for the migration",
      )
    }
  }
  Ok(())
}

///|
/// Reports how many of the latest live entries are operator state and how many
/// are host-reserved commit metadata. Kept pure so the classification is the
/// same one the shard router uses.
fn state_entry_is_host(key : String) -> Bool {
  key == STATE_PROGRESS_KEY || key.has_prefix(HOST_STATE_PREFIX)
}

///|
fn state_migrate(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let from = flags.require("from-topic")
  let to = flags.require("to-topic")
  if from == to {
    fail("state migrate: --from-topic and --to-topic must differ")
  }
  let dry_run = flags.get("dry-run") is Some(_)
  let link = peer_link(flags)
  let source = match StateContext::open_remote(remote, from, link) {
    Ok(ctx) => ctx
    Err(e) => fail("state migrate: \{e}")
  }
  let target_partitions = match state_topic_partitions(remote, to, link) {
    Ok(n) => n
    Err(e) => fail("state migrate: destination \{e}")
  }
  match state_require_empty_destination(remote, to, link) {
    Ok(_) => ()
    Err(e) => fail("state migrate: \{e}")
  }
  let keys : Array[String] = []
  for key, value in source.view {
    if value.length() > 0 {
      keys.push(key)
    }
  }
  keys.sort()
  let groups : Map[Int32, Array[@protocol.Record]] = {}
  let now = @env.now().reinterpret_as_int64()
  let mut operator_count = 0
  let mut host_count = 0
  for key in keys {
    let value = match source.view.get(key) {
      Some(value) => value
      None => continue
    }
    let bytes = @utf8.encode(key)
    if state_entry_is_host(key) {
      host_count += 1
    } else {
      operator_count += 1
    }
    let shard = state_record_shard(bytes, target_partitions)
    let group = match groups.get(shard) {
      Some(group) => group
      None => {
        let group : Array[@protocol.Record] = []
        groups[shard] = group
        group
      }
    }
    group.push(@protocol.Record::{
      timestamp: now,
      key: bytes,
      value,
      headers: [],
    })
  }
  let order = state_shard_append_order(target_partitions)
  if dry_run {
    println(
      "state migrate (dry run): \{operator_count} operator key(s) and \{host_count} host record(s) from \{from}[\{source.partitions}] would be written to \{to}[\{target_partitions}]; host records go last",
    )
    cli_exit(0)
  }
  let mut written = 0
  for shard in order {
    match groups.get(shard) {
      Some(group) =>
        if group.length() > 0 {
          match append_to_cluster_partition(remote, to, shard, group, link) {
            Ok(_) => written += group.length()
            Err(e) => fail("state migrate: \{e}")
          }
        }
      None => ()
    }
  }
  println(
    "state migrated: \{operator_count} operator key(s) and \{host_count} host record(s) from \{from}[\{source.partitions}] to \{to}[\{target_partitions}] (\{written} record(s) written); point the pipeline at \{to} next",
  )
  cli_exit(0)
}

///|
/// `state migrate --dry-run` should never construct a write path; keep the
/// branch above as the only early exit so a future edit cannot turn the plan
/// into a partial append.
