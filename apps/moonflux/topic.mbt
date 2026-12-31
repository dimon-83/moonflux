// SPDX-License-Identifier: Apache-2.0
// topic: the control plane's metadata verbs, from the command line
// (P3, docs/cli-roadmap.md §3.3). Creating a topic is *declaring* it:
// the command reports what was declared, and placement follows on the
// control plane's next reconcile — never as a side effect of the
// command itself, which is what keeps the whole design level-triggered.

///|
/// `moonflux topic <verb> [flags]`
fn cmd_topic(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("topic: missing verb (create, alter, list, delete)")
  }
  let verb = argv[0]
  let rest = if argv.length() > 1 {
    argv[1:argv.length()].to_owned()
  } else {
    []
  }
  match verb {
    "create" => topic_create(rest)
    "alter" => topic_alter(rest)
    "list" => topic_list(rest)
    "delete" => topic_delete(rest)
    _ =>
      fail("topic: unknown verb '\{verb}' (known: create, alter, list, delete)")
  }
}

///|
/// `moonflux topic create --name T [--partitions N] [--replication-factor R] --remote host:port`
fn topic_create(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let name = flags.require("name")
  let partitions = match flags.get("partitions") {
    Some(text) => parse_positive(text, "partitions")
    None => 1
  }
  let rf = match flags.get("replication-factor") {
    Some(text) => parse_positive(text, "replication-factor")
    None => 1
  }
  let wire = @client.WireTopic::{ name, partitions, replication_factor: rf, }
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_TOPIC_CREATE,
      @client.encode_wire_topic(wire),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => fail("topic create: \{e}")
  }
  let created = match @client.decode_wire_topic(payload) {
    Ok(created) => created
    Err(e) => fail("topic create: \{e}")
  }
  println(
    "declared topic \{created.name} (\{created.partitions} partition(s), \{created.replication_factor} replica(s)); on a cluster, placement follows on the next reconcile",
  )
  cli_exit(0)
}

///|
/// `moonflux topic alter --name T --partitions N --remote host:port`
/// Grows an existing declaration. Existing partitions keep their index and
/// their data; only indexes >= the old count are new. The replication factor
/// is not alterable here, and shrinking is refused. Placement of the new
/// partitions follows on the control plane's next reconcile.
fn topic_alter(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let name = flags.require("name")
  let partitions = match flags.get("partitions") {
    Some(text) => parse_positive(text, "partitions")
    None =>
      fail(
        "topic alter: --partitions N is required (only partition growth is supported)",
      )
  }
  let wire = @client.WireTopic::{ name, partitions, replication_factor: 0, }
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_TOPIC_ALTER,
      @client.encode_wire_topic(wire),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => fail("topic alter: \{e}")
  }
  let updated = match @client.decode_wire_topic(payload) {
    Ok(updated) => updated
    Err(e) => fail("topic alter: \{e}")
  }
  println(
    "topic \{updated.name} now has \{updated.partitions} partition(s), \{updated.replication_factor} replica(s); new partitions are placed on the next reconcile, existing data is untouched",
  )
  cli_exit(0)
}

///|
/// `moonflux topic list --remote host:port`
fn topic_list(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let payload = match
    control_call_secure(remote, @client.CMD_TOPIC_LIST, b"", peer_link(flags)) {
    Ok(payload) => payload
    Err(e) => fail("topic list: \{e}")
  }
  let topics = match @client.decode_wire_topics(payload) {
    Ok(topics) => topics
    Err(e) => fail("topic list: \{e}")
  }
  for topic in topics {
    println(
      "\{topic.name}\tpartitions=\{topic.partitions}\treplication_factor=\{topic.replication_factor}",
    )
  }
  cli_exit(0)
}

///|
/// `moonflux topic delete --name T --remote host:port`
fn topic_delete(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let name = flags.require("name")
  let wire = @client.WireTopic::{ name, partitions: 0, replication_factor: 0, }
  match
    control_call_secure(
      remote,
      @client.CMD_TOPIC_DELETE,
      @client.encode_wire_topic(wire),
      peer_link(flags),
    ) {
    Ok(_) => ()
    Err(e) => fail("topic delete: \{e}")
  }
  println(
    "deleted topic \{name}: undeclared, and on a standalone serve its data is removed with it (a cluster's placement follows on the next reconcile)",
  )
  cli_exit(0)
}

///|
/// Parses a positive integer flag, with the flag's name in the error.
fn parse_positive(text : String, flag : String) -> Int32 {
  let value = match
    (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
    Ok(value) => value
    Err(_) => fail("--\{flag} must be an integer (got '\{text}')")
  }
  if value <= 0 {
    fail("--\{flag} must be positive (got \{value})")
  }
  value
}
