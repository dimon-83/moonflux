// SPDX-License-Identifier: Apache-2.0
// cluster: the control-plane view from the command line (P3).
// Read-only for now: `nodes` asks a control plane what it can see.
// Mutating verbs (topic create, then placement per docs/cli-roadmap.md
// §3.3) arrive with the metadata store in T24 — a command that
// changes cluster state must land together with the state it changes.

///|
/// `moonflux cluster <verb> [flags]`
fn cmd_cluster(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("cluster: missing verb (nodes)")
  }
  let verb = argv[0]
  let rest = if argv.length() > 1 {
    argv[1:argv.length()].to_owned()
  } else {
    []
  }
  match verb {
    "nodes" => cluster_nodes(rest)
    "status" => cluster_status(rest)
    "leader" => cluster_leader(rest)
    "offsets" => cluster_offsets(rest)
    "segments" => cluster_segments(rest)
    "compact" => cluster_compact(rest)
    "drain" => cluster_drain(rest)
    "retire" => cluster_retire(rest)
    "move-leader" => cluster_move_leader(rest)
    "move-replica" => cluster_move_replica(rest)
    "rebalance" => cluster_rebalance(rest)
    "spu" => cluster_spu_list(rest)
    "metadata" => cluster_metadata(rest)
    _ =>
      fail(
        "cluster: unknown verb '\{verb}' (known: nodes, status, leader, offsets, segments, compact, drain, retire, move-leader, move-replica, rebalance, spu, metadata)",
      )
  }
}

///|
/// One drain control request, returning the control plane's view of the node.
fn node_drain_call(
  remote : String,
  address : String,
  op : Int32,
  flags : Flags,
) -> @client.NodeDrainStatus {
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_NODE_DRAIN,
      @client.encode_node_drain_request(address, op),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => fail("cluster drain: \{e}")
  }
  match @client.decode_node_drain_status(payload) {
    Ok(status) => status
    Err(e) => fail("cluster drain: \{e}")
  }
}

///|
/// `moonflux cluster drain --node ADDR [--wait|--cancel] --remote <sc>`:
/// move every partition this data node leads to caught-up replicas without
/// stopping the node. `--wait` returns only once the node leads nothing and
/// no handoff is pending, which is the precondition for stopping it during a
/// rolling upgrade. The node stays a follower (and keeps its copy) unless
/// `--cancel` withdraws the drain, which is refused while a nomination is
/// mid-flight.
fn cluster_drain(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let address = flags.require("node")
  let cancel = flags.get("cancel") is Some(_)
  let wait = flags.get("wait") is Some(_)
  let status_only = flags.get("status") is Some(_)
  if cancel && wait {
    fail("cluster drain: --cancel and --wait are mutually exclusive")
  }
  if status_only && (cancel || wait) {
    fail("cluster drain: --status cannot be combined with --cancel or --wait")
  }
  let op = if status_only {
    @client.NODE_DRAIN_STATUS
  } else if cancel {
    @client.NODE_DRAIN_CANCEL
  } else {
    @client.NODE_DRAIN_START
  }
  let mut status = node_drain_call(remote, address, op, flags)
  if wait {
    let mut waited = 0
    while status.led > 0 || status.pending > 0 {
      if waited >= 100 {
        fail(
          "cluster drain: \{address} still leads \{status.led} partition(s) with \{status.pending} pending handoff(s) after 10s",
        )
      }
      cli_sleep_ms(100)
      waited += 1
      status = node_drain_call(
        remote,
        address,
        @client.NODE_DRAIN_STATUS,
        flags,
      )
    }
  }
  println(
    "drain \{address}: active=\{status.active} led=\{status.led} pending=\{status.pending}",
  )
  cli_exit(0)
}

///|
/// One controlled leader-move control call.
fn node_move_leader_call(
  remote : String,
  flags : Flags,
  op : Int32,
  topic : String,
  partition : Int32,
  target : String,
) -> @client.LeaderMoveStatus {
  let request = @client.MoveLeaderRequest::{ op, topic, partition, target, }
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_MOVE_LEADER,
      @client.encode_move_leader_request(request),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => fail("cluster move-leader: \{e}")
  }
  match @client.decode_leader_move_status(payload) {
    Ok(status) => status
    Err(e) => fail("cluster move-leader: \{e}")
  }
}

///|
/// `moonflux cluster move-leader --topic T [--partition P] --to ADDR
/// [--wait|--status|--cancel] --remote <sc>`: move leadership of one partition
/// to a named caught-up replica. The old leader first steps down (hidden from
/// views for two heartbeats), then the target is nominated and confirms; the
/// replica set is unchanged. `--wait` polls until the move is no longer active
/// (20 second bound) and requires the target to be the leader at the end;
/// `--cancel` is refused once the nomination is in flight.
fn cluster_move_leader(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let topic = flags.require("topic")
  let partition = match flags.get("partition") {
    Some(text) => parse_partition_flag(text)
    None => 0
  }
  let target = match flags.get("to") {
    Some(target) => target
    None => ""
  }
  let status_only = flags.get("status") is Some(_)
  let wait = flags.get("wait") is Some(_)
  let cancel = flags.get("cancel") is Some(_)
  if (status_only && (wait || cancel)) || (cancel && wait) {
    fail(
      "cluster move-leader: --status, --cancel and --wait are mutually exclusive",
    )
  }
  let op = if status_only {
    @client.LEADER_MOVE_STATUS
  } else if cancel {
    @client.LEADER_MOVE_CANCEL
  } else {
    @client.LEADER_MOVE_START
  }
  if op == @client.LEADER_MOVE_START && target.length() == 0 {
    fail("cluster move-leader: --to ADDR is required to start a move")
  }
  let mut status = node_move_leader_call(
    remote, flags, op, topic, partition, target,
  )
  if wait {
    let mut waited = 0
    while status.active {
      if waited >= 200 {
        fail(
          "cluster move-leader: the move of \{topic}[\{partition}] to \{target} is still active after 20s",
        )
      }
      cli_sleep_ms(100)
      waited += 1
      status = node_move_leader_call(
        remote,
        flags,
        @client.LEADER_MOVE_STATUS,
        topic,
        partition,
        "",
      )
    }
    if status.leader != target {
      fail(
        "cluster move-leader: the move of \{topic}[\{partition}] ended with \{status.leader} leading, not \{target}",
      )
    }
  }
  println(
    "move-leader \{topic}[\{partition}]: active=\{status.active} leader=\{status.leader} target=\{status.target}",
  )
  cli_exit(0)
}

///|
/// One retirement control call.
fn node_retire_call(
  remote : String,
  address : String,
  op : Int32,
  flags : Flags,
) -> @client.NodeRetireStatus {
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_NODE_RETIRE,
      @client.encode_node_retire_request(address, op),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => fail("cluster retire: \{e}")
  }
  match @client.decode_node_retire_status(payload) {
    Ok(status) => status
    Err(e) => fail("cluster retire: \{e}")
  }
}

///|
/// `moonflux cluster retire --node ADDR [--wait|--cancel] --remote <sc>`:
/// evacuate every leader and follower slot from one data node. Leaders move
/// through the drain, follower slots through learner migrations to the least
/// loaded eligible spu, and once no replica references the node it is marked
/// retired and excluded from new placement and balance targets. `--wait`
/// returns when the node holds nothing, with a 20 second bound; `--cancel`
/// withdraws only retire-owned migrations and the drain retirement started.
fn cluster_retire(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let address = flags.require("node")
  let cancel = flags.get("cancel") is Some(_)
  let wait = flags.get("wait") is Some(_)
  let status_only = flags.get("status") is Some(_)
  if cancel && wait {
    fail("cluster retire: --cancel and --wait are mutually exclusive")
  }
  if status_only && (cancel || wait) {
    fail("cluster retire: --status cannot be combined with --cancel or --wait")
  }
  let op = if status_only {
    @client.NODE_RETIRE_STATUS
  } else if cancel {
    @client.NODE_RETIRE_CANCEL
  } else {
    @client.NODE_RETIRE_START
  }
  let mut status = node_retire_call(remote, address, op, flags)
  if wait {
    let mut waited = 0
    while status.active && !status.retired {
      if waited >= 200 {
        fail(
          "cluster retire: \{address} still has \{status.replicas} replica(s) (led \{status.led}, pending \{status.pending}) after 20s",
        )
      }
      cli_sleep_ms(100)
      waited += 1
      status = node_retire_call(
        remote,
        address,
        @client.NODE_RETIRE_STATUS,
        flags,
      )
    }
  }
  if cancel {
    println("retirement cancelled for \{address}")
  }
  println(
    "retire \{address}: active=\{status.active} retired=\{status.retired} replicas=\{status.replicas} led=\{status.led} pending=\{status.pending}",
  )
  cli_exit(0)
}

///|
/// One rebalance control call.
fn node_rebalance_call(
  remote : String,
  flags : Flags,
  op : Int32,
  target : String,
  topic : String,
) -> Result[@client.RebalanceStatus, String] {
  let request = @client.RebalanceRequest::{ op, target, topic, }
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_CLUSTER_REBALANCE,
      @client.encode_rebalance_request(request),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => return Err(e)
  }
  @client.decode_rebalance_status(payload)
}

///|
/// `moonflux cluster rebalance`: with `--to ADDR`, move every eligible
/// follower slot onto one named target (decision 226); with `--auto`, let the
/// control plane plan and start follower moves across online data nodes
/// (decision 228). Both keep the leader, skip rf=1 partitions, and support
/// `--topic`, `--wait | --status | --cancel` and `--remote <sc>`. `--auto`
/// also takes `--max-moves N` (default 8) and `--dry-run` to print the plan
/// without starting anything.
fn cluster_rebalance(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let topic = flags.get("topic") |> unwrap_or("")
  let status_only = flags.get("status") is Some(_)
  let wait = flags.get("wait") is Some(_)
  let cancel = flags.get("cancel") is Some(_)
  if (status_only && (wait || cancel)) || (cancel && wait) {
    fail(
      "cluster rebalance: --status, --cancel and --wait are mutually exclusive",
    )
  }
  let auto = flags.get("auto") is Some(_)
  let leaders = flags.get("leaders") is Some(_)
  let repair = flags.get("repair") is Some(_)
  if repair {
    if auto {
      fail("cluster rebalance: --repair and --auto are mutually exclusive")
    }
    if leaders {
      fail("cluster rebalance: --repair and --leaders are mutually exclusive")
    }
    if flags.get("to") is Some(_) {
      fail("cluster rebalance: --repair and --to are mutually exclusive")
    }
    cluster_repair(flags, remote, topic, status_only, wait, cancel)
  } else if leaders {
    if auto {
      fail("cluster rebalance: --leaders and --auto are mutually exclusive")
    }
    if flags.get("to") is Some(_) {
      fail("cluster rebalance: --leaders and --to are mutually exclusive")
    }
    cluster_leader_balance(flags, remote, topic, status_only, wait, cancel)
  } else if auto {
    if flags.get("to") is Some(_) {
      fail("cluster rebalance: --auto and --to are mutually exclusive")
    }
    cluster_rebalance_auto(flags, remote, topic, status_only, wait, cancel)
  } else {
    if flags.get("dry-run") is Some(_) || flags.get("max-moves") is Some(_) {
      fail(
        "cluster rebalance: --dry-run and --max-moves are only valid with --auto, --leaders or --repair",
      )
    }
    cluster_rebalance_to(flags, remote, topic, status_only, wait, cancel)
  }
}

///|
/// The explicit-target half of `cluster rebalance`: every eligible follower
/// slot on the named node, reusing the controlled learner migration.
fn cluster_rebalance_to(
  flags : Flags,
  remote : String,
  topic : String,
  status_only : Bool,
  wait : Bool,
  cancel : Bool,
) -> Unit {
  let target = flags.require("to")
  let op = if status_only {
    @client.REBALANCE_STATUS
  } else if cancel {
    @client.REBALANCE_CANCEL
  } else {
    @client.REBALANCE_START
  }
  let mut reply = match node_rebalance_call(remote, flags, op, target, topic) {
    Ok(status) => status
    Err(e) => fail("cluster rebalance: \{e}")
  }
  if status_only {
    println(
      "rebalance to \{target}: pending=\{reply.pending} learner migration(s)",
    )
    cli_exit(0)
  }
  if cancel {
    println(
      "rebalance cancelled for \{target}: pending=\{reply.pending} learner migration(s)",
    )
    cli_exit(0)
  }
  if wait {
    let mut waited = 0
    while reply.pending > 0 {
      if waited >= 200 {
        fail(
          "cluster rebalance: \{reply.pending} learner migration(s) towards \{target} are still pending after 20s; check the learner and the control-plane log",
        )
      }
      cli_sleep_ms(100)
      waited += 1
      reply = match
        node_rebalance_call(
          remote,
          flags,
          @client.REBALANCE_STATUS,
          target,
          topic,
        ) {
        Ok(s) => s
        Err(e) => fail("cluster rebalance: \{e}")
      }
    }
    println("rebalance to \{target}: no pending learner migrations remain")
  } else {
    println(
      "rebalance to \{target}: \{reply.pending} learner migration(s) pending (the leader stays)",
    )
  }
  cli_exit(0)
}

///|
/// One automatic-balance control call.
fn node_balance_call(
  remote : String,
  flags : Flags,
  op : Int32,
  topic : String,
  max_moves : Int32,
) -> Result[@client.BalanceReply, String] {
  let request = @client.BalanceRequest::{ op, topic, max_moves, }
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_CLUSTER_BALANCE,
      @client.encode_balance_request(request),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => return Err(e)
  }
  @client.decode_balance_reply(payload)
}

///|
/// The automatic half of `cluster rebalance --auto`: ask the control plane to
/// plan follower moves from overloaded to underloaded online data nodes (or
/// print that plan with --dry-run), then optionally wait for the automatic
/// migrations to drain. Explicit move-replica/rebalance migrations are neither
/// waited on nor withdrawn here.
fn cluster_rebalance_auto(
  flags : Flags,
  remote : String,
  topic : String,
  status_only : Bool,
  wait : Bool,
  cancel : Bool,
) -> Unit {
  let dry_run = flags.get("dry-run") is Some(_)
  if dry_run && (status_only || wait || cancel) {
    fail(
      "cluster rebalance --auto: --dry-run cannot be combined with --wait, --status or --cancel",
    )
  }
  let max_moves = match flags.get("max-moves") {
    Some(text) => {
      let value = parse_positive(text, "max-moves")
      if value > 1024 {
        fail("cluster rebalance --auto: --max-moves must be at most 1024")
      }
      value
    }
    None => 8
  }
  let op = if status_only {
    @client.BALANCE_STATUS
  } else if cancel {
    @client.BALANCE_CANCEL
  } else if dry_run {
    @client.BALANCE_PLAN
  } else {
    @client.BALANCE_START
  }
  let moves = if op == @client.BALANCE_STATUS || op == @client.BALANCE_CANCEL {
    0
  } else {
    max_moves
  }
  let mut reply = match node_balance_call(remote, flags, op, topic, moves) {
    Ok(reply) => reply
    Err(e) => fail("cluster rebalance --auto: \{e}")
  }
  if status_only {
    println(
      "rebalance --auto: pending=\{reply.pending} automatic learner migration(s)",
    )
    cli_exit(0)
  }
  if cancel {
    println(
      "rebalance --auto cancelled: withdrew \{reply.started} automatic learner migration(s), pending=\{reply.pending}",
    )
    cli_exit(0)
  }
  if dry_run {
    if reply.plan.length() > 0 {
      for line in reply.plan.split("\n") {
        if line.length() > 0 {
          println(line)
        }
      }
    } else {
      println("rebalance --auto: no moves needed")
    }
    println(
      "rebalance --auto plan: \{reply.started} move(s), dry run (nothing started)",
    )
    cli_exit(0)
  }
  let started = reply.started
  if reply.plan.length() > 0 {
    for line in reply.plan.split("\n") {
      if line.length() > 0 {
        println(line)
      }
    }
  }
  if wait {
    let mut waited = 0
    while reply.pending > 0 {
      if waited >= 200 {
        fail(
          "cluster rebalance --auto: \{reply.pending} automatic learner migration(s) are still pending after 20s; check the learners and the control-plane log",
        )
      }
      cli_sleep_ms(100)
      waited += 1
      reply = match
        node_balance_call(remote, flags, @client.BALANCE_STATUS, topic, 0) {
        Ok(reply) => reply
        Err(e) => fail("cluster rebalance --auto: \{e}")
      }
    }
    println(
      "rebalance --auto: no pending automatic learner migrations remain (started \{started} move(s))",
    )
  } else {
    println(
      "rebalance --auto: started \{reply.started} learner migration(s), pending=\{reply.pending} (the leader stays)",
    )
  }
  cli_exit(0)
}

///|
/// `cluster rebalance --repair`: replace replicas on offline data nodes with
/// learners on healthy online spus. Plans by topic/index, keeps the leader,
/// and supports --dry-run, --max-moves, --wait/--status/--cancel and an
/// optional topic filter. Only repair-owned migrations are counted/cancelled.
fn cluster_repair(
  flags : Flags,
  remote : String,
  topic : String,
  status_only : Bool,
  wait : Bool,
  cancel : Bool,
) -> Unit {
  let dry_run = flags.get("dry-run") is Some(_)
  if dry_run && (status_only || wait || cancel) {
    fail(
      "cluster rebalance --repair: --dry-run cannot be combined with --wait, --status or --cancel",
    )
  }
  let max_moves = match flags.get("max-moves") {
    Some(text) => {
      let value = parse_positive(text, "max-moves")
      if value > 1024 {
        fail("cluster rebalance --repair: --max-moves must be at most 1024")
      }
      value
    }
    None => 8
  }
  let op = if status_only {
    @client.BALANCE_REPAIR_STATUS
  } else if cancel {
    @client.BALANCE_REPAIR_CANCEL
  } else if dry_run {
    @client.BALANCE_REPAIR_PLAN
  } else {
    @client.BALANCE_REPAIR_START
  }
  let moves = if op == @client.BALANCE_REPAIR_STATUS ||
    op == @client.BALANCE_REPAIR_CANCEL {
    0
  } else {
    max_moves
  }
  let mut reply = match node_balance_call(remote, flags, op, topic, moves) {
    Ok(reply) => reply
    Err(e) => fail("cluster rebalance --repair: \{e}")
  }
  if status_only {
    println("rebalance --repair: pending=\{reply.pending} repair migration(s)")
    cli_exit(0)
  }
  if cancel {
    println(
      "rebalance --repair cancelled: withdrew \{reply.started} repair migration(s), pending=\{reply.pending}",
    )
    cli_exit(0)
  }
  let started = reply.started
  if dry_run {
    if reply.plan.length() > 0 {
      for line in reply.plan.split("\n") {
        if line.length() > 0 {
          println(line)
        }
      }
    } else {
      println("rebalance --repair: no moves needed")
    }
    println(
      "rebalance --repair plan: \{reply.started} move(s), dry run (nothing started)",
    )
    cli_exit(0)
  }
  if reply.plan.length() > 0 {
    for line in reply.plan.split("\n") {
      if line.length() > 0 {
        println(line)
      }
    }
  }
  if wait {
    let mut waited = 0
    while reply.pending > 0 {
      if waited >= 200 {
        fail(
          "cluster rebalance --repair: \{reply.pending} repair migration(s) are still pending after 20s; check the control-plane log",
        )
      }
      cli_sleep_ms(100)
      waited += 1
      reply = match
        node_balance_call(
          remote,
          flags,
          @client.BALANCE_REPAIR_STATUS,
          topic,
          0,
        ) {
        Ok(reply) => reply
        Err(e) => fail("cluster rebalance --repair: \{e}")
      }
    }
    println(
      "rebalance --repair: no pending repair migrations remain (started \{started} move(s))",
    )
  } else {
    println(
      "rebalance --repair: started \{reply.started} repair migration(s), pending=\{reply.pending}",
    )
  }
  cli_exit(0)
}

///|
/// `cluster rebalance --leaders`: automatic leader distribution across online
/// replicas. Plans moves by leader count (high to low), uses the same
/// controlled leader-move primitive, and supports --dry-run, --max-moves,
/// --wait/--status/--cancel and an optional topic filter. Only moves owned by
/// leader balance are counted/cancelled here; explicit move-leader moves stay.
fn cluster_leader_balance(
  flags : Flags,
  remote : String,
  topic : String,
  status_only : Bool,
  wait : Bool,
  cancel : Bool,
) -> Unit {
  let dry_run = flags.get("dry-run") is Some(_)
  if dry_run && (status_only || wait || cancel) {
    fail(
      "cluster rebalance --leaders: --dry-run cannot be combined with --wait, --status or --cancel",
    )
  }
  let max_moves = match flags.get("max-moves") {
    Some(text) => {
      let value = parse_positive(text, "max-moves")
      if value > 1024 {
        fail("cluster rebalance --leaders: --max-moves must be at most 1024")
      }
      value
    }
    None => 8
  }
  let op = if status_only {
    @client.BALANCE_LEADER_STATUS
  } else if cancel {
    @client.BALANCE_LEADER_CANCEL
  } else if dry_run {
    @client.BALANCE_LEADER_PLAN
  } else {
    @client.BALANCE_LEADER_START
  }
  let moves = if op == @client.BALANCE_LEADER_STATUS ||
    op == @client.BALANCE_LEADER_CANCEL {
    0
  } else {
    max_moves
  }
  let mut reply = match node_balance_call(remote, flags, op, topic, moves) {
    Ok(reply) => reply
    Err(e) => fail("cluster rebalance --leaders: \{e}")
  }
  if status_only {
    println(
      "rebalance --leaders: pending=\{reply.pending} automatic leader move(s)",
    )
    cli_exit(0)
  }
  if cancel {
    println(
      "rebalance --leaders cancelled: withdrew \{reply.started} automatic leader move(s), pending=\{reply.pending}",
    )
    cli_exit(0)
  }
  let started = reply.started
  if dry_run {
    if reply.plan.length() > 0 {
      for line in reply.plan.split("\n") {
        if line.length() > 0 {
          println(line)
        }
      }
    } else {
      println("rebalance --leaders: no moves needed")
    }
    println(
      "rebalance --leaders plan: \{reply.started} move(s), dry run (nothing started)",
    )
    cli_exit(0)
  }
  if reply.plan.length() > 0 {
    for line in reply.plan.split("\n") {
      if line.length() > 0 {
        println(line)
      }
    }
  }
  if wait {
    let mut waited = 0
    while reply.pending > 0 {
      if waited >= 200 {
        fail(
          "cluster rebalance --leaders: \{reply.pending} automatic leader move(s) are still pending after 20s; check the control-plane log",
        )
      }
      cli_sleep_ms(100)
      waited += 1
      reply = match
        node_balance_call(
          remote,
          flags,
          @client.BALANCE_LEADER_STATUS,
          topic,
          0,
        ) {
        Ok(reply) => reply
        Err(e) => fail("cluster rebalance --leaders: \{e}")
      }
    }
    println(
      "rebalance --leaders: no pending automatic leader moves remain (started \{started} move(s))",
    )
  } else {
    println(
      "rebalance --leaders: started \{reply.started} leader move(s), pending=\{reply.pending}",
    )
  }
  cli_exit(0)
}

///|
/// One replica-migration control call.
fn node_replica_migrate_call(
  remote : String,
  flags : Flags,
  op : Int32,
  topic : String,
  partition : Int32,
  from : String,
  to : String,
) -> Result[@client.ReplicaMigrateStatus, String] {
  let request = @client.ReplicaMigrateRequest::{
    op,
    topic,
    partition,
    from,
    to,
  }
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_REPLICA_MIGRATE,
      @client.encode_replica_migrate_request(request),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => return Err(e)
  }
  @client.decode_replica_migrate_status(payload)
}

///|
/// `moonflux cluster move-replica --topic T [--partition N] --from A --to B
/// [--wait | --status | --cancel] --remote <sc>`: replace one follower of a
/// partition with a learner only after the learner has caught up to the
/// leader's log end. The leader is never moved (drain it first); the voting
/// set changes in one in-place swap, keeping the replication factor, and the
/// high watermark does not move backwards.
fn cluster_move_replica(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let topic = flags.require("topic")
  let partition = match flags.get("partition") {
    Some(text) => parse_partition_flag(text)
    None => 0
  }
  let status_only = flags.get("status") is Some(_)
  let wait = flags.get("wait") is Some(_)
  let cancel = flags.get("cancel") is Some(_)
  if (status_only && (wait || cancel)) || (cancel && wait) {
    fail(
      "cluster move-replica: --status, --cancel and --wait are mutually exclusive",
    )
  }
  let from = flags.get("from") |> unwrap_or("")
  let to = flags.get("to") |> unwrap_or("")
  if !status_only && !cancel {
    if from.length() == 0 || to.length() == 0 {
      fail(
        "cluster move-replica: --from <follower> and --to <new replica> are required",
      )
    }
  }
  let op = if status_only {
    @client.REPLICA_MIGRATE_STATUS
  } else if cancel {
    @client.REPLICA_MIGRATE_CANCEL
  } else {
    @client.REPLICA_MIGRATE_START
  }
  let mut reply = match
    node_replica_migrate_call(remote, flags, op, topic, partition, from, to) {
    Ok(status) => status
    Err(e) => fail("cluster move-replica: \{e}")
  }
  if status_only {
    println(
      "replica migration \{topic}[\{partition}]: pending=\{reply.pending} leader=\{reply.leader} replicas=\{reply.replicas.join(",")}",
    )
    cli_exit(0)
  }
  if cancel {
    println(
      "replica migration cancelled for \{topic}[\{partition}]; replicas=\{reply.replicas.join(",")}",
    )
    cli_exit(0)
  }
  if wait {
    let mut waited = 0
    while reply.pending ||
          !reply.replicas.contains(to) ||
          reply.replicas.contains(from) {
      if waited >= 200 {
        fail(
          "cluster move-replica: \{topic}[\{partition}] was not switched within 20s (pending=\{reply.pending}, replicas=\{reply.replicas.join(",")}); check the learner's catch-up and the control-plane log",
        )
      }
      cli_sleep_ms(100)
      waited += 1
      reply = match
        node_replica_migrate_call(
          remote,
          flags,
          @client.REPLICA_MIGRATE_STATUS,
          topic,
          partition,
          from,
          to,
        ) {
        Ok(s) => s
        Err(e) => fail("cluster move-replica: \{e}")
      }
    }
    println(
      "replica migration complete: \{topic}[\{partition}] replaced \{from} with \{to} (leader \{reply.leader}, replicas=\{reply.replicas.join(",")})",
    )
  } else {
    println(
      "replica migration started: \{topic}[\{partition}] \{from} -> \{to} (waiting for \{to} to catch up; the leader stays \{reply.leader})",
    )
  }
  cli_exit(0)
}

///|
/// `moonflux cluster nodes --remote host:port` — prints the online
/// nodes the control plane knows, one per line:
///   <id>:<role>\t<address>\tleo=<n>
/// Sorted by the control plane, so repeated reads are comparable.
fn cluster_nodes(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  // a control plane must be asked, not guessed: explicit --remote or a
  // current profile (resolve_remote's refusal names both ways)
  let remote = resolve_remote(flags)
  let payload = match
    control_call_secure(remote, @client.CMD_NODES, b"", peer_link(flags)) {
    Ok(payload) => payload
    Err(e) => fail("cluster nodes: \{e}")
  }
  let nodes = match @client.decode_nodes(payload) {
    Ok(nodes) => nodes
    Err(e) => fail("cluster nodes: \{e}")
  }
  for node in nodes {
    println(
      "\{node.id}:\{@client.role_name(node.role)}\t\{node.address}\tleo=\{node.leo}",
    )
  }
  cli_exit(0)
}

///|
/// `moonflux cluster leader --topic T [--partition N] --remote <control
/// plane>` — prints the address that leads that partition (partition 0
/// when the flag is absent), or nothing when the control plane has no
/// assignment (a legitimate state: the exit code distinguishes it from
/// a failed query).
fn cluster_leader(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let topic = flags.require("topic")
  let partition = match flags.get("partition") {
    Some(text) => parse_partition_flag(text)
    None => 0
  }
  let ref = @client.PartitionRef::{ topic, partition, }
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_LEADER,
      @client.encode_partition_ref(ref),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => fail("cluster leader: \{e}")
  }
  let view = match @client.decode_partition_view(payload) {
    Ok(view) => view
    Err(e) => fail("cluster leader: \{e}")
  }
  if view.leader.length() == 0 {
    cli_exit(3) // no assignment yet — not an error
  }
  println(view.leader)
  cli_exit(0)
}

///|
/// `moonflux cluster offsets --topic T [--partition N] --remote <node>`
/// — prints `<hw> <leo>` for the partition, asked of the node that
/// holds it (the leader owns the progress ledger; asking a follower
/// would answer a different question).
fn cluster_offsets(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let topic = flags.require("topic")
  let partition = match flags.get("partition") {
    Some(text) => parse_partition_flag(text)
    None => 0
  }
  // the request always names its partition (P7): watermarks are per
  // partition, so there is no "the" watermark to ask for implicitly
  let ask = @client.encode_partition_ref(@client.PartitionRef::{
    topic,
    partition,
  })
  let payload = match
    control_call_secure(remote, @client.CMD_OFFSET_INFO, ask, peer_link(flags)) {
    Ok(payload) => payload
    Err(e) => fail("cluster offsets: \{e}")
  }
  let (hw, leo) = match @client.decode_offset_info(payload) {
    Ok(pair) => pair
    Err(e) => fail("cluster offsets: \{e}")
  }
  println("\{hw} \{leo}")
  cli_exit(0)
}

///|
/// `--partition N`: one rule for the flag, wherever it appears.
fn parse_partition_flag(text : String) -> Int32 {
  match (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
    Ok(n) if n >= 0 => n
    _ => fail("--partition expects a non-negative integer, got \{text}")
  }
}

///|
/// `moonflux cluster compact --topic T [--partition N] --remote <leader>`
/// — one keyed-compaction pass (P14): every record below the committed
/// floor whose key occurs again below it is dropped, and the survivors
/// keep their offsets. Asked of a node that hosts the partition: every
/// replica compacts its own copy — the copies must agree about what a
/// keyed log contains, or a failover would resurrect deleted keys.
/// Prints one line per rewritten segment (base, frames before/after,
/// records dropped, bytes before/after) and a summary line; the floor
/// itself is the node's to compute, from its committed prefix lowered
/// by the groups' floors — the same number retention uses. Every
/// replica of the partition is compacted with its own copy in mind (the
/// copies must agree about a keyed log), so point this at each node
/// that hosts it, not only the leader.
fn cluster_compact(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let topic = flags.require("topic")
  let partition = match flags.get("partition") {
    Some(text) => parse_partition_flag(text)
    None => 0
  }
  let ref = @client.PartitionRef::{ topic, partition, }
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_COMPACT,
      @client.encode_partition_ref(ref),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => fail("cluster compact: \{e}")
  }
  let rewritten = match @client.decode_wire_compactions(payload) {
    Ok(entries) => entries
    Err(e) => fail("cluster compact: \{e}")
  }
  let mut dropped = 0
  let mut freed = 0
  for seg in rewritten {
    dropped += seg.dropped_records
    freed += seg.bytes_before - seg.bytes_after
    println(
      "\{seg.base}\t\{seg.frames_before}\t\{seg.frames_after}\t\{seg.dropped_records}\t\{seg.bytes_before}\t\{seg.bytes_after}",
    )
  }
  println(
    "compacted \{rewritten.length()} segment(s) of \{topic}[\{partition}]: \{dropped} records dropped, \{freed} bytes freed",
  )
  cli_exit(0)
}

///|
/// `moonflux cluster segments --topic T [--partition N] --remote <node>`
/// — the partition's segments, oldest first: which offsets each covers
/// and how many bytes it costs. Asked of the node that holds the
/// partition, because the disk is that node's fact (P8).
fn cluster_segments(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let topic = flags.require("topic")
  let partition = match flags.get("partition") {
    Some(text) => parse_partition_flag(text)
    None => 0
  }
  let ref = @client.PartitionRef::{ topic, partition, }
  let payload = match
    control_call_secure(
      remote,
      @client.CMD_SEGMENTS,
      @client.encode_partition_ref(ref),
      peer_link(flags),
    ) {
    Ok(payload) => payload
    Err(e) => fail("cluster segments: \{e}")
  }
  let segments = match @client.decode_wire_segments(payload) {
    Ok(segments) => segments
    Err(e) => fail("cluster segments: \{e}")
  }
  for seg in segments {
    println("\{seg.base}\t\{seg.records}\t\{seg.bytes}")
  }
  cli_exit(0)
}

///|
/// `moonflux cluster status --remote <control plane>` — the operator's
/// one-screen view: the nodes it can see, the topics declared, and who
/// leads each partition. It asks the control plane for the placement
/// and each leader for its watermarks, so the numbers are the leaders'
/// own rather than the control plane's memory of them.
fn cluster_status(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let nodes_payload = match
    control_call_secure(remote, @client.CMD_NODES, b"", peer_link(flags)) {
    Ok(payload) => payload
    Err(e) => fail("cluster status: \{e}")
  }
  let nodes = match @client.decode_nodes(nodes_payload) {
    Ok(nodes) => nodes
    Err(e) => fail("cluster status: \{e}")
  }
  let topics_payload = match
    control_call_secure(remote, @client.CMD_TOPIC_LIST, b"", peer_link(flags)) {
    Ok(payload) => payload
    Err(e) => fail("cluster status: \{e}")
  }
  let topics = match @client.decode_wire_topics(topics_payload) {
    Ok(topics) => topics
    Err(e) => fail("cluster status: \{e}")
  }
  let online = nodes.length()
  println("nodes")
  for node in nodes {
    println(
      "  \{node.id}:\{@client.role_name(node.role)}	\{node.address}	leo=\{node.leo}",
    )
  }
  if online == 0 {
    println("  (none registered)")
  }
  println("topics")
  if topics.length() == 0 {
    println("  (none declared)")
  }
  for topic in topics {
    println(
      "  \{topic.name}	partitions=\{topic.partitions}	replication_factor=\{topic.replication_factor}",
    )
    // placement and watermarks per partition: what an operator
    // actually needs to answer "is this topic healthy?"
    for index in 0..<topic.partitions {
      let ref = @client.PartitionRef::{ topic: topic.name, partition: index, }
      let view_payload = match
        control_call_secure(
          remote,
          @client.CMD_LEADER,
          @client.encode_partition_ref(ref),
          peer_link(flags),
        ) {
        Ok(payload) => payload
        Err(_) => continue
      }
      let view = match @client.decode_partition_view(view_payload) {
        Ok(view) => view
        Err(_) => continue
      }
      if view.leader.length() == 0 {
        let pending = if view.nominated.length() > 0 {
          ", election pending -> \{view.nominated}"
        } else {
          ""
        }
        println("    [\{index}] no leader\{pending}")
        continue
      }
      let offsets = match
        control_call_secure(
          view.leader,
          @client.CMD_OFFSET_INFO,
          @client.encode_partition_ref(ref),
          peer_link(flags),
        ) {
        Ok(payload) =>
          match @client.decode_offset_info(payload) {
            Ok(pair) => "hw=\{pair.0} leo=\{pair.1}"
            Err(_) => "hw=? leo=?"
          }
        Err(_) => "hw=? leo=? (leader unreachable)"
      }
      // who holds a partition, not just how many: an operator asking
      // "is this partition healthy?" needs to see which node to go
      // looking at (P7)
      println(
        "    [\{index}] leader=\{view.leader} replicas=\{format_addresses(view.replicas)} \{offsets}",
      )
    }
  }
  cli_exit(0)
}

///|
/// `moonflux partition list --topic T --remote <control plane | serve>`
/// — the per-partition observability face (cli-roadmap §3.3, the
/// reference's `partition list`): one flat row per partition with who
/// leads it, who holds it, and how far it has come. A composition of
/// the same three questions `cluster status` asks, narrowed to one
/// topic; it works against a serve as well, because a standalone
/// broker answers LEADER for everything it hosts (P22).
fn partition_list(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let topic = flags.require("topic")
  let link = peer_link(flags)
  let topics_payload = match
    control_call_secure(remote, @client.CMD_TOPIC_LIST, b"", link) {
    Ok(payload) => payload
    Err(e) => fail("partition list: \{e}")
  }
  let topics = match @client.decode_wire_topics(topics_payload) {
    Ok(topics) => topics
    Err(e) => fail("partition list: \{e}")
  }
  let mut count = -1
  for candidate in topics {
    if candidate.name == topic {
      count = candidate.partitions
    }
  }
  if count < 0 {
    fail(
      "partition list: topic \{topic} is not declared or hosted there (topic list shows what exists)",
    )
  }
  println("partition\tleader\treplicas\thw\tleo")
  for index in 0..<count {
    let ref = @client.PartitionRef::{ topic, partition: index, }
    let (leader, replicas) = match
      control_call_secure(
        remote,
        @client.CMD_LEADER,
        @client.encode_partition_ref(ref),
        link,
      ) {
      Ok(payload) =>
        match @client.decode_partition_view(payload) {
          Ok(view) =>
            if view.leader.length() == 0 {
              ("(election pending)", format_addresses(view.replicas))
            } else {
              (view.leader, format_addresses(view.replicas))
            }
          Err(_) => ("?", "?")
        }
      Err(_) => ("?", "?")
    }
    let (hw, leo) = if leader.length() == 0 ||
      leader == "?" ||
      leader == "(election pending)" {
      ("?", "?")
    } else {
      match
        control_call_secure(
          leader,
          @client.CMD_OFFSET_INFO,
          @client.encode_partition_ref(ref),
          link,
        ) {
        Ok(payload) =>
          match @client.decode_offset_info(payload) {
            Ok(pair) => (pair.0.to_string(), pair.1.to_string())
            Err(_) => ("?", "?")
          }
        Err(_) => ("?", "?")
      }
    }
    println("\{index}\t\{leader}\t\{replicas}\t\{hw}\t\{leo}")
  }
  cli_exit(0)
}

///|
/// `moonflux cluster spu list --remote <control plane>` — the nodes as
/// the control plane sees them, with what each one holds: the
/// registered set (id, address, role, log end) joined with the
/// placement views into per-node hosting counts. Composed client-side
/// from answers the control plane already serves; a per-node disk-byte
/// total would need the nodes to report it, which is a protocol
/// addition, not a query (left out rather than approximated).
fn cluster_spu_list(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let remote = resolve_remote(flags)
  let link = peer_link(flags)
  let nodes_payload = match
    control_call_secure(remote, @client.CMD_NODES, b"", link) {
    Ok(payload) => payload
    Err(e) => fail("cluster spu list: \{e}")
  }
  let nodes = match @client.decode_nodes(nodes_payload) {
    Ok(nodes) => nodes
    Err(e) => fail("cluster spu list: \{e}")
  }
  let topics_payload = match
    control_call_secure(remote, @client.CMD_TOPIC_LIST, b"", link) {
    Ok(payload) => payload
    Err(e) => fail("cluster spu list: \{e}")
  }
  let topics = match @client.decode_wire_topics(topics_payload) {
    Ok(topics) => topics
    Err(e) => fail("cluster spu list: \{e}")
  }
  let hosted : Map[String, Int32] = {}
  let topic_names : Map[String, Map[String, Bool]] = {}
  for topic in topics {
    for index in 0..<topic.partitions {
      let ref = @client.PartitionRef::{ topic: topic.name, partition: index, }
      let view = match
        control_call_secure(
          remote,
          @client.CMD_LEADER,
          @client.encode_partition_ref(ref),
          link,
        ) {
        Ok(payload) =>
          match @client.decode_partition_view(payload) {
            Ok(view) => view
            Err(_) => continue
          }
        Err(_) => continue
      }
      for address in view.replicas {
        let seen = match hosted.get(address) {
          Some(count) => count
          None => 0
        }
        hosted[address] = seen + 1
        match topic_names.get(address) {
          Some(set) => set[topic.name] = true
          None => {
            let set : Map[String, Bool] = {}
            set[topic.name] = true
            topic_names[address] = set
          }
        }
      }
    }
  }
  println("spu\taddress\trole\tleo\thosted-partitions\ttopics")
  for node in nodes {
    let held = match hosted.get(node.address) {
      Some(count) => count
      None => 0
    }
    let topic_count = match topic_names.get(node.address) {
      Some(set) => set.length()
      None => 0
    }
    println(
      "\{node.id}\t\{node.address}\t\{@client.role_name(node.role)}\t\{node.leo}\t\{held}\t\{topic_count}",
    )
  }
  cli_exit(0)
}

///|
/// `moonflux partition <verb>` — the partition observability family.
fn cmd_partition(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("partition: missing verb (list)")
  }
  let verb = argv[0]
  let rest = if argv.length() > 1 {
    argv[1:argv.length()].to_owned()
  } else {
    []
  }
  match verb {
    "list" => partition_list(rest)
    _ => fail("partition: unknown verb '\{verb}' (known: list)")
  }
}

///|
/// `moonflux cluster metadata <verb>` — the control plane's OWN document,
/// from the command line. `backup`/`restore` are the answer to the largest
/// risk in docs/production-readiness.md §3: the control plane keeps its
/// declarations in one file, and a corrupt or lost file means lost topics.
///
/// The snapshot is a plain JSON document, so it is portable off the host —
/// that is the point. It carries a CRC-32C over the metadata text so a
/// truncated copy is refused by name instead of restoring silently half a
/// cluster. CRC detects corruption, NOT tampering: an attacker who can
/// rewrite the snapshot can rewrite the checksum, and this is stated rather
/// than implied (the threat model of a backup file is the filesystem's).
fn cluster_metadata(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("cluster metadata: missing verb (show|backup|restore)")
  }
  let verb = argv[0]
  let rest = if argv.length() > 1 {
    argv[1:argv.length()].to_owned()
  } else {
    []
  }
  match verb {
    "show" => cluster_metadata_show(rest)
    "backup" => cluster_metadata_backup(rest)
    "restore" => cluster_metadata_restore(rest)
    _ =>
      fail(
        "cluster metadata: unknown verb '\{verb}' (known: show, backup, restore)",
      )
  }
}

///|
/// How a snapshot document declares itself. A restore that does not check
/// this would happily read someone else's JSON (a spec, a cassette, a
/// metrics dump) and write it as cluster state.
const METADATA_SNAPSHOT_KIND : String = "moonflux.metadata-snapshot"

///|
/// The snapshot format's own version, separate from the metadata revision:
/// the format can change without the cluster's revision meaning anything
/// different.
const METADATA_SNAPSHOT_VERSION : Int32 = 1

///|
fn cluster_metadata_show(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let store = file_metadata_store(data_dir)
  let metadata = match (store.load)() {
    Ok(metadata) => metadata
    Err(e) => fail("cluster metadata show: \{json_error_text(e)}")
  }
  if flags.get("json") is Some(_) {
    println(encode_metadata_doc(metadata).stringify(indent=2))
    return
  }
  println("data dir    \{data_dir}")
  println("revision    \{metadata.version}")
  println("topics      \{metadata.topics.length()}")
  for topic in metadata.topics {
    println(
      "  \{topic.name}\tpartitions=\{topic.partitions}\trf=\{topic.replication_factor}",
    )
  }
  println("function sets \{metadata.function_sets.length()}")
  for set in metadata.function_sets {
    println("  \{set.name}\trevision=\{set.revision}")
  }
}

///|
/// The metadata document as JSON — one encoder for both the store's file and
/// a snapshot's payload, so a backup cannot be a slightly different shape
/// from the thing it backs up.
pub fn encode_metadata_doc(metadata : ClusterMetadata) -> Json {
  let items : Array[Json] = []
  for topic in metadata.topics {
    let doc : Map[String, Json] = {}
    doc["name"] = Json::string(topic.name)
    doc["partitions"] = Json::number(topic.partitions.to_double())
    doc["replication_factor"] = Json::number(
      topic.replication_factor.to_double(),
    )
    items.push(Json::object(doc))
  }
  let set_items : Array[Json] = []
  for set in metadata.function_sets {
    set_items.push(encode_function_set_doc(set))
  }
  let root : Map[String, Json] = {}
  root["version"] = Json::number(metadata.version.to_double())
  root["topics"] = Json::array(items)
  root["function_sets"] = Json::array(set_items)
  Json::object(root)
}

///|
fn cluster_metadata_backup(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let out = flags.require("out")
  let store = file_metadata_store(data_dir)
  let metadata = match (store.load)() {
    Ok(metadata) => metadata
    Err(e) =>
      fail(
        "cluster metadata backup: refusing to snapshot a store that does not load: \{json_error_text(e)}",
      )
  }
  let payload = encode_metadata_doc(metadata).stringify(indent=2)
  let checksum = @codec.crc32c(@utf8.encode(payload))
  let root : Map[String, Json] = {}
  root["kind"] = Json::string(METADATA_SNAPSHOT_KIND)
  root["snapshot_version"] = Json::number(METADATA_SNAPSHOT_VERSION.to_double())
  root["taken_from"] = Json::string(data_dir)
  root["revision"] = Json::number(metadata.version.to_double())
  root["checksum"] = Json::string(checksum.to_string())
  root["metadata"] = @json.parse(payload[0:payload.length()]) catch {
    e => fail("cluster metadata backup: cannot re-read its own encoding: \{e}")
  }
  let text = Json::object(root).stringify(indent=2)
  match @fs.write_file(out, @utf8.encode(text[0:text.length()])) {
    Ok(_) => ()
    Err(e) => fail("cluster metadata backup: write \{out}: \{e}")
  }
  note(
    "wrote \{out}: revision \{metadata.version}, \{metadata.topics.length()} topic declaration(s), \{metadata.function_sets.length()} function set(s), crc32c \{checksum}",
  )
}

///|
fn cluster_metadata_restore(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let input = flags.require("in")
  let force = flags.get("force") is Some(_)
  let bytes = match @fs.read_file(input) {
    Ok(bytes) => bytes
    Err(e) => fail("cluster metadata restore: read \{input}: \{e}")
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  let json = @json.parse(text[0:text.length()]) catch {
    e => fail("cluster metadata restore: \{input} is not valid JSON: \{e}")
  }
  let root = match json {
    Object(obj) => obj
    _ => fail("cluster metadata restore: \{input} must be a JSON object")
  }
  match root.get("kind") {
    Some(String(kind)) =>
      if kind != METADATA_SNAPSHOT_KIND {
        fail(
          "cluster metadata restore: \{input} is a '\{kind}', not a '\{METADATA_SNAPSHOT_KIND}'",
        )
      }
    _ =>
      fail(
        "cluster metadata restore: \{input} has no kind; expected '\{METADATA_SNAPSHOT_KIND}'",
      )
  }
  match root.get("snapshot_version") {
    Some(Number(n)) =>
      if n.to_int() != METADATA_SNAPSHOT_VERSION {
        fail(
          "cluster metadata restore: snapshot format version \{n.to_int()} is not \{METADATA_SNAPSHOT_VERSION}",
        )
      }
    _ =>
      fail(
        "cluster metadata restore: \{input} has no snapshot_version; expected \{METADATA_SNAPSHOT_VERSION}",
      )
  }
  let payload_json = match root.get("metadata") {
    Some(metadata) => metadata
    None => fail("cluster metadata restore: \{input} has no metadata payload")
  }
  let payload = payload_json.stringify(indent=2)
  let claimed = match root.get("checksum") {
    Some(String(text)) => text
    _ => fail("cluster metadata restore: \{input} has no checksum")
  }
  let actual = @codec.crc32c(@utf8.encode(payload)).to_string()
  if claimed != actual {
    fail(
      "cluster metadata restore: checksum mismatch (snapshot says \{claimed}, the payload is \{actual}); the file is corrupt",
    )
  }
  // the payload is written through the store's own decoder: a snapshot is
  // not a second format, it is the same document with an envelope
  let store = file_metadata_store(data_dir)
  let local = match (store.load)() {
    Ok(local) => local
    Err(e) =>
      fail(
        "cluster metadata restore: local store does not load: \{json_error_text(e)}",
      )
  }
  let restored = match decode_metadata_doc(payload_json) {
    Ok(metadata) => metadata
    Err(e) => fail("cluster metadata restore: \{json_error_text(e)}")
  }
  if restored.version < local.version && !force {
    fail(
      "cluster metadata restore: the snapshot is at revision \{restored.version}, this node is at \{local.version}; restoring would go backwards (pass --force to discard the newer local declarations)",
    )
  }
  // the restore is itself a write, so the result is a NEW revision: a
  // running control plane that saw revision N must not see it go back to N-1
  let base_version = if restored.version > local.version {
    restored.version
  } else {
    local.version
  }
  let next_version = base_version + 1L
  let applied = ClusterMetadata::{
    topics: restored.topics,
    function_sets: restored.function_sets,
    version: next_version,
  }
  match (store.save)(applied) {
    Ok(_) => ()
    Err(e) => fail("cluster metadata restore: save: \{json_error_text(e)}")
  }
  note(
    "restored \{applied.topics.length()} topic declaration(s) and \{applied.function_sets.length()} function set(s) into \{data_dir}: revision \{local.version} -> \{applied.version}",
  )
}

///|
/// The metadata document decoder, shared with the store's file reader so a
/// snapshot cannot be accepted with a shape the store would reject.
pub fn decode_metadata_doc(
  json : Json,
) -> Result[ClusterMetadata, MetadataError] {
  let obj = match json {
    Object(obj) => obj
    _ => return Err(Corrupt("metadata must be a JSON object"))
  }
  let version = match obj.get("version") {
    Some(Number(n)) => n.to_int64()
    _ => 0L
  }
  let topics : Array[ClusterMetadataTopic] = []
  match obj.get("topics") {
    Some(Array(items)) =>
      for item in items {
        match decode_topic_doc(item) {
          Ok(topic) => topics.push(topic)
          Err(e) => return Err(e)
        }
      }
    Some(_) => return Err(Corrupt("topics must be an array"))
    None => ()
  }
  let function_sets : Array[ClusterMetadataFunctionSet] = []
  match obj.get("function_sets") {
    Some(Array(items)) =>
      for item in items {
        match decode_function_set_doc(item) {
          Ok(set) => function_sets.push(set)
          Err(e) => return Err(e)
        }
      }
    Some(_) => return Err(Corrupt("function_sets must be an array"))
    None => ()
  }
  Ok(ClusterMetadata::{ topics, function_sets, version, })
}

///|
/// The one place a MetadataError becomes text a person reads. The store's
/// own variants already say what is wrong; this only keeps the CLI's
/// messages uniform.
pub fn json_error_text(e : MetadataError) -> String {
  match e {
    Corrupt(msg) => "corrupt: \{msg}"
    Conflict(msg) => "conflict: \{msg}"
    Storage(msg) => "storage: \{msg}"
    Rejected(msg) => "rejected: \{msg}"
  }
}
