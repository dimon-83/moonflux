// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for apps/moonflux's node table — the control plane's
// liveness bookkeeping. The E2E gate proves it over real processes;
// these prove the transitions are exactly right, including the ones
// that are hard to time reliably in a shell script.

///|
fn rec(id : String, role : @client.NodeRole, leo : Int64) -> @client.NodeRecord {
  @client.NodeRecord::{ id, role, address: "127.0.0.1:1", leo, }
}

///|
test "first contact registers, later contact updates the same entry" {
  let table = NodeTable::new(1000)
  assert_true(table.observe(rec("spu-a", Spu, 0L), [], 100L))
  assert_eq(table.entries.length(), 1)
  assert_true(table.observe(rec("spu-a", Spu, 5L), [], 200L))
  assert_eq(table.entries.length(), 1)
  assert_eq(table.entries[0].record.leo, 5L)
  assert_eq(table.entries[0].last_seen_ms, 200L)
  assert_true(table.entries[0].online)
}

///|
test "a node goes offline only after the timeout, and only once" {
  let table = NodeTable::new(1000)
  let _ = table.observe(rec("spu-a", Spu, 0L), [], 100L)
  // within the window: still online
  assert_eq(table.sweep(1099L).length(), 0)
  assert_true(table.entries[0].online)
  // past the window: one transition, reported once
  assert_eq(table.sweep(1101L), ["spu-a"])
  assert_true(!table.entries[0].online)
  // and never again while it stays silent — level-triggered, not a
  // per-tick event stream
  assert_eq(table.sweep(5000L).length(), 0)
  assert_eq(table.sweep(9000L).length(), 0)
}

///|
test "a heartbeat revives an offline node" {
  let table = NodeTable::new(1000)
  let _ = table.observe(rec("spu-a", Spu, 0L), [], 100L)
  assert_eq(table.sweep(1101L).length(), 1)
  assert_true(!table.entries[0].online)
  // a heartbeat is enough: liveness is derived from the last report,
  // so there is no separate "come back" message to get wrong
  let _ = table.observe(rec("spu-a", Spu, 12L), [], 1200L)
  assert_true(table.entries[0].online)
  assert_eq(table.snapshot().length(), 1)
  // and the revival is not reported as another offline transition:
  // the clock restarted from the heartbeat, not from the old report
  assert_eq(table.sweep(2100L).length(), 0)
  assert_true(table.entries[0].online)
}

///|
test "the snapshot lists online nodes, id-sorted" {
  let table = NodeTable::new(1000)
  let _ = table.observe(rec("spu-c", Spu, 0L), [], 10L)
  let _ = table.observe(rec("spu-a", Spu, 0L), [], 10L)
  let _ = table.observe(rec("sc-1", Sc, 0L), [], 10L)
  assert_eq(table.snapshot().map(fn(r) { r.id }), ["sc-1", "spu-a", "spu-c"])
  // a dead node drops out of the snapshot but stays in the table, so
  // its identity is remembered if it comes back
  let _ = table.sweep(5000L)
  assert_eq(table.snapshot().length(), 0)
  assert_eq(table.entries.length(), 3)
}

///|
test "placement state remembers assignments and pending offers" {
  let state = PlacementState::new("/tmp/moonflux-placement-test-nonexistent")
  assert_eq(state.state.partitions.length(), 0)
  // a fresh control plane knows nothing; the view answers "nobody
  // leads" rather than inventing a leader
  let view = state.view("events", 0)
  assert_eq(view.leader, "")
  assert_eq(view.replicas.length(), 0)
  assert_eq(view.nominated, "")
}

///|
test "a promotion without a nomination is refused" {
  let state = PlacementState::new("/tmp/moonflux-placement-test-nonexistent")
  // no election was ever offered: a node claiming the partition is
  // promoting itself, which is exactly what must not be accepted
  match state.confirm("events", 0, "127.0.0.1:2") {
    Err(msg) => assert_true(msg.contains("without a nomination"))
    Ok(_) => abort("an unrequested promotion must be refused")
  }
}

///|
test "a nomination offered to one node cannot be claimed by another" {
  let state = PlacementState::new("/tmp/moonflux-placement-test-nonexistent")
  state.set_nomination("events[0]", "127.0.0.1:2")
  assert_eq(state.nomination_of("events[0]"), Some("127.0.0.1:2"))
  match state.confirm("events", 0, "127.0.0.1:3") {
    Err(msg) => assert_true(msg.contains("was offered to"))
    Ok(_) => abort("a stranger must not claim the offer")
  }
  // the right node is accepted, and the offer is consumed
  match state.confirm("events", 0, "127.0.0.1:2") {
    Ok(_) => ()
    Err(e) => abort("the nominated node should be accepted: \{e}")
  }
  assert_eq(state.nomination_of("events[0]"), None)
}

///|
test "the ledger yardstick is the best surviving copy" {
  // this mirrors what elect_fallen_leaders does: measure lag against
  // the furthest-along replica, not against the vanished leader
  let progress : Array[@replica.ReplicaProgress] = [
    @replica.ReplicaProgress::{ spu: "a", leo: 3L, },
    @replica.ReplicaProgress::{ spu: "b", leo: 1200L, },
  ]
  let ledger = match @replica.ProgressLedger::new("b", progress) {
    Ok(ledger) => ledger
    Err(e) => abort("ledger: \{e}")
  }
  let policy = @replica.LrsPolicy::{
    max_lag_records: @replica.DEFAULT_MAX_LAG,
  }
  // asking with a as the reference would call b "caught up" and
  // measure nothing; with b as the yardstick, a is far behind
  assert_eq(@replica.lag_of(ledger, "a"), Some(1197L))
  assert_true(!@replica.has_vote(ledger, policy, "a"))
  // and b — the yardstick itself — is eligible by definition
  assert_true(@replica.has_vote(ledger, policy, "b"))
}

///|
test "a pending nomination hides the old leader from every view" {
  let state = PlacementState::new("/tmp/moonflux-placement-test-nonexistent")
  let pid = @cluster.PartitionId::{ topic: "events", index: 0, }
  state.state = @cluster.ClusterState::{
    partitions: [
      @cluster.ReplicaSet::{
        partition: pid,
        leader: "127.0.0.1:1",
        replicas: ["127.0.0.1:1", "127.0.0.1:2"],
      },
    ],
  }
  state.online = ["127.0.0.1:1", "127.0.0.1:2"]
  assert_eq(state.view("events", 0).leader, "127.0.0.1:1")
  state.set_nomination("events[0]", "127.0.0.1:2")
  let view = state.view("events", 0)
  assert_eq(view.leader, "")
  assert_eq(view.nominated, "127.0.0.1:2")
  let assignments = state.assignments_for("127.0.0.1:1")
  assert_eq(assignments.length(), 1)
  assert_eq(assignments[0].leader, "")
  state.clear_nomination("events[0]")
  assert_eq(state.view("events", 0).leader, "127.0.0.1:1")
}

///|
test "an offline nominee is cleared so a live old leader is visible again" {
  let state = PlacementState::new("/tmp/moonflux-placement-test-nonexistent")
  let pid = @cluster.PartitionId::{ topic: "events", index: 0, }
  state.state = @cluster.ClusterState::{
    partitions: [
      @cluster.ReplicaSet::{
        partition: pid,
        leader: "127.0.0.1:1",
        replicas: ["127.0.0.1:1", "127.0.0.1:2"],
      },
    ],
  }
  let table = NodeTable::new(3000)
  let _ = table.observe(rec("spu-a", Spu, 3L), [], 100L)
  state.set_nomination("events[0]", "127.0.0.1:9")
  state.elect_fallen_leaders(table)
  assert_eq(state.nomination_of("events[0]"), None)
  assert_eq(state.view("events", 0).leader, "127.0.0.1:1")
}

///|
/// One online data node at a known address, for balance planning tests.
fn balance_table(addresses : Array[String]) -> NodeTable {
  let table = NodeTable::new(3000)
  for addr in addresses {
    let _ = table.observe(
      @client.NodeRecord::{ id: addr, role: Spu, address: addr, leo: 0L, },
      [],
      100L,
    )
  }
  table
}

///|
fn balance_rs(
  topic : String,
  index : Int32,
  leader : String,
  replicas : Array[String],
) -> @cluster.ReplicaSet {
  @cluster.ReplicaSet::{
    partition: @cluster.PartitionId::{ topic, index, },
    leader,
    replicas,
  }
}

///|
fn balance_state(
  sets : Array[@cluster.ReplicaSet],
  dir : String,
) -> PlacementState {
  let state = PlacementState::new(dir)
  state.state = @cluster.ClusterState::{ partitions: sets, }
  state
}

///|
test "automatic balance plans multi-target follower moves, never the leader, and skips rf=1" {
  let a = "127.0.0.1:1"
  let b = "127.0.0.1:2"
  let c = "127.0.0.1:3"
  let d = "127.0.0.1:4"
  let table = balance_table([a, b, c, d])
  let state = balance_state(
    [
      balance_rs("events", 0, a, [a, b]),
      balance_rs("events", 1, a, [a, b]),
      balance_rs("events", 2, b, [b, a]),
      balance_rs("events", 3, b, [b, a]),
      balance_rs("solo", 0, a, [a]),
    ],
    "/tmp/moonflux-placement-test-nonexistent",
  )
  let two = state.plan_balance(table, "", 2)
  assert_eq(two.length(), 2)
  // the solo leader adds one to A's load, so the largest gain is A->C first
  assert_eq(two[0], ("events", 2, a, c))
  assert_eq(two[1], ("events", 0, b, d))
  let four = state.plan_balance(table, "", 8)
  assert_eq(four.length(), 4)
  assert_eq(four[0], ("events", 2, a, c))
  assert_eq(four[1], ("events", 0, b, d))
  assert_eq(four[2], ("events", 3, a, c))
  assert_eq(four[3], ("events", 1, b, d))
  for m in four {
    assert_true(m.0 != "solo")
  }
  // a topic filter narrows the partitions that may move
  let only_two = state.plan_balance(table, "events", 8)
  assert_eq(only_two.length(), 4)
}

///|
test "pending migrations count at their destination and block their partition" {
  let a = "127.0.0.1:1"
  let b = "127.0.0.1:2"
  let c = "127.0.0.1:3"
  let d = "127.0.0.1:4"
  let table = balance_table([a, b, c, d])
  let state = balance_state(
    [
      balance_rs("events", 0, a, [a, b]),
      balance_rs("events", 1, a, [a, b]),
      balance_rs("events", 2, b, [b, a]),
      balance_rs("events", 3, b, [b, a]),
    ],
    "/tmp/moonflux-placement-test-nonexistent",
  )
  state.migrations.push(ReplicaMigration::{
    topic: "events",
    partition: 0,
    from: b,
    to: c,
    auto: false,
    retire: false,
    repair: false,
  })
  let plan = state.plan_balance(table, "", 8)
  assert_eq(plan.length(), 3)
  assert_eq(plan[0], ("events", 2, a, d))
  assert_eq(plan[1], ("events", 1, b, c))
  assert_eq(plan[2], ("events", 3, a, d))
  for m in plan {
    assert_true(m.1 != 0)
  }
}

///|
test "automatic balance migrations persist their auto flag and cancel leaves explicit moves alone" {
  let a = "127.0.0.1:1"
  let b = "127.0.0.1:2"
  let c = "127.0.0.1:3"
  let d = "127.0.0.1:4"
  let dir = "/tmp/moonflux-balance-state-test"
  let _ = @fs.remove_dir_all(dir)
  let _ = @fs.mkdirs(dir)
  let table = balance_table([a, b, c, d])
  let state = balance_state(
    [
      balance_rs("events", 0, a, [a, b]),
      balance_rs("events", 1, a, [a, b]),
      balance_rs("events", 2, b, [b, a]),
      balance_rs("events", 3, b, [b, a]),
    ],
    dir,
  )
  let (started, plan) = state.start_balance(table, "", 2)
  assert_eq(started, 2)
  assert_eq(plan.length(), 2)
  assert_eq(state.balance_pending(), 2)
  assert_eq(state.migrations.length(), 2)
  assert_true(state.migrations[0].auto)
  // a control-plane restart reads the flag back from cluster-state.json
  let loaded = PlacementState::new(dir)
  assert_eq(loaded.balance_pending(), 2)
  assert_true(loaded.migrations[0].auto)
  assert_eq(loaded.migrations[0].topic, "events")
  // an explicit migration in the same state is not withdrawn by auto cancel
  loaded.migrations.push(ReplicaMigration::{
    topic: "manual",
    partition: 0,
    from: "127.0.0.1:8",
    to: "127.0.0.1:9",
    auto: false,
    retire: false,
    repair: false,
  })
  let removed = loaded.cancel_balance()
  assert_eq(removed, 2)
  assert_eq(loaded.balance_pending(), 0)
  assert_eq(loaded.migrations.length(), 1)
  let again = PlacementState::new(dir)
  assert_eq(again.migrations.length(), 1)
  assert_true(!again.migrations[0].auto)
  let _ = @fs.remove_dir_all(dir)
}

///|
test "automatic balance is classified as a tenant-scoped cluster infrastructure command" {
  assert_eq(cluster_infra_action(@client.CMD_CLUSTER_BALANCE), Some("balance"))
}

///|
test "retire_start refuses an rf=1 partition and marks nothing" {
  let a = "127.0.0.1:1"
  let b = "127.0.0.1:2"
  let table = balance_table([a, b])
  let state = balance_state(
    [balance_rs("solo", 0, a, [a])],
    "/tmp/moonflux-placement-test-nonexistent",
  )
  match state.retire_start(a, table) {
    Err(e) => assert_true(e.contains("has only this replica"))
    Ok(_) => abort("retiring a sole replica must be refused")
  }
  assert_eq(state.retiring.length(), 0)
  assert_eq(state.retired.length(), 0)
  assert_eq(state.migrations.length(), 0)
}

///|
test "retire state persists and cancel withdraws only retire-owned moves" {
  let a = "127.0.0.1:1"
  let b = "127.0.0.1:2"
  let c = "127.0.0.1:3"
  let dir = "/tmp/moonflux-retire-state-test"
  let _ = @fs.remove_dir_all(dir)
  let _ = @fs.mkdirs(dir)
  let state = balance_state([balance_rs("events", 0, b, [b, a])], dir)
  state.retiring.push(a)
  state.retired.push("127.0.0.1:9")
  state.migrations.push(ReplicaMigration::{
    topic: "events",
    partition: 0,
    from: a,
    to: c,
    auto: false,
    retire: true,
    repair: false,
  })
  state.migrations.push(ReplicaMigration::{
    topic: "events",
    partition: 1,
    from: b,
    to: c,
    auto: true,
    retire: false,
    repair: false,
  })
  state.save()
  let loaded = PlacementState::new(dir)
  assert_true(loaded.is_retiring(a))
  assert_true(loaded.is_retired("127.0.0.1:9"))
  assert_eq(loaded.migrations.length(), 2)
  assert_true(loaded.migrations[0].retire)
  assert_true(loaded.migrations[1].auto)
  match loaded.retire_cancel(a) {
    Ok(_) => ()
    Err(e) => abort("cancelling an active retirement failed: \{e}")
  }
  assert_true(!loaded.is_retiring(a))
  assert_true(loaded.is_retired("127.0.0.1:9"))
  assert_eq(loaded.migrations.length(), 1)
  assert_true(loaded.migrations[0].auto)
  assert_true(!loaded.migrations[0].retire)
  let again = PlacementState::new(dir)
  assert_eq(again.migrations.length(), 1)
  assert_eq(again.retiring.length(), 0)
  assert_true(again.is_retired("127.0.0.1:9"))
  let _ = @fs.remove_dir_all(dir)
}

///|
test "node retirement is classified as a tenant-scoped cluster infrastructure command" {
  assert_eq(cluster_infra_action(@client.CMD_NODE_RETIRE), Some("retire"))
}

///|
test "a leader move hides the old leader until the move is withdrawn or confirmed" {
  let a = "127.0.0.1:1"
  let b = "127.0.0.1:2"
  let dir = "/tmp/moonflux-leader-move-view-test"
  let _ = @fs.remove_dir_all(dir)
  let _ = @fs.mkdirs(dir)
  let state = balance_state([balance_rs("events", 0, a, [a, b])], dir)
  state.online = [a, b]
  assert_eq(state.view("events", 0).leader, a)
  state.leader_moves.push(LeaderMove::{
    topic: "events",
    partition: 0,
    from: a,
    to: b,
    beats: 0,
    auto: false,
  })
  assert_true(state.leader_move_busy("events", 0))
  assert_true(state.leader_evicting("events", 0, a))
  assert_eq(state.view("events", 0).leader, "")
  let assignments = state.assignments_for(a)
  assert_eq(assignments.length(), 1)
  assert_eq(assignments[0].leader, "")
  let status = state.leader_move_status("events", 0)
  assert_true(status.active)
  assert_eq(status.leader, a)
  assert_eq(status.target, b)
  match state.cancel_leader_move("events", 0) {
    Ok(_) => ()
    Err(e) =>
      abort("cancelling a leader move without a nomination failed: \{e}")
  }
  assert_true(!state.leader_move_busy("events", 0))
  assert_eq(state.view("events", 0).leader, a)
  let done = state.leader_move_status("events", 0)
  assert_true(!done.active)
  assert_eq(done.leader, a)
  assert_eq(done.target, "")
  let _ = @fs.remove_dir_all(dir)
}

///|
test "leader moves persist their targets and reset their heartbeat proof on load" {
  let a = "127.0.0.1:1"
  let b = "127.0.0.1:2"
  let dir = "/tmp/moonflux-leader-move-state-test"
  let _ = @fs.remove_dir_all(dir)
  let _ = @fs.mkdirs(dir)
  let state = balance_state([balance_rs("events", 0, a, [a, b])], dir)
  state.leader_moves.push(LeaderMove::{
    topic: "events",
    partition: 0,
    from: a,
    to: b,
    beats: 2,
    auto: false,
  })
  state.save()
  let loaded = PlacementState::new(dir)
  assert_eq(loaded.leader_moves.length(), 1)
  assert_eq(loaded.leader_moves[0].from, a)
  assert_eq(loaded.leader_moves[0].to, b)
  // heartbeat proof is session state: after a restart the step-down is re-run
  assert_eq(loaded.leader_moves[0].beats, 0)
  match loaded.cancel_leader_move("events", 0) {
    Ok(_) => ()
    Err(e) => abort("cancelling a restored leader move failed: \{e}")
  }
  let again = PlacementState::new(dir)
  assert_eq(again.leader_moves.length(), 0)
  let _ = @fs.remove_dir_all(dir)
}

///|
test "leader move refuses a target that is not a replica or is the current leader" {
  let a = "127.0.0.1:1"
  let b = "127.0.0.1:2"
  let c = "127.0.0.1:3"
  let table = balance_table([a, b, c])
  let state = balance_state(
    [balance_rs("events", 0, a, [a, b])],
    "/tmp/moonflux-placement-test-nonexistent",
  )
  match state.start_leader_move("events", 0, a, table) {
    Err(e) => assert_true(e.contains("already the leader"))
    Ok(_) => abort("moving leadership to the current leader must be refused")
  }
  match state.start_leader_move("events", 0, c, table) {
    Err(e) => assert_true(e.contains("not a replica"))
    Ok(_) => abort("moving leadership to a non-replica must be refused")
  }
  assert_eq(state.leader_moves.length(), 0)
}

///|
test "leader move is classified as a tenant-scoped cluster infrastructure command" {
  assert_eq(cluster_infra_action(@client.CMD_MOVE_LEADER), Some("move-leader"))
}

///|
test "automatic leader balance plans moves from a node with too many leaders to a replica with fewer" {
  let a = "127.0.0.1:1"
  let b = "127.0.0.1:2"
  let table = balance_table([a, b])
  let dir = "/tmp/moonflux-leader-balance-test"
  let _ = @fs.remove_dir_all(dir)
  let _ = @fs.mkdirs(dir)
  let state = balance_state(
    [
      balance_rs("events", 0, a, [a, b]),
      balance_rs("events", 1, a, [a, b]),
      balance_rs("events", 2, a, [a, b]),
      balance_rs("events", 3, a, [a, b]),
    ],
    dir,
  )
  let plan = state.plan_leader_balance(table, "", 8)
  assert_eq(plan.length(), 2)
  assert_eq(plan[0], ("events", 0, a, b))
  assert_eq(plan[1], ("events", 1, a, b))
  let (started, applied) = state.start_leader_balance(table, "", 1)
  assert_eq(started, 1)
  assert_eq(applied.length(), 1)
  assert_eq(state.leader_balance_pending(), 1)
  assert_true(state.leader_moves[0].auto)
  // an explicit manual move (auto=false) is not withdrawn by leader balance
  state.leader_moves.push(LeaderMove::{
    topic: "manual",
    partition: 0,
    from: a,
    to: b,
    beats: 0,
    auto: false,
  })
  match state.cancel_leader_balance() {
    Ok(removed) => assert_eq(removed, 1)
    Err(e) => abort("cancelling an un-nominated leader balance failed: \{e}")
  }
  assert_eq(state.leader_balance_pending(), 0)
  assert_eq(state.leader_moves.length(), 1)
  assert_true(!state.leader_moves[0].auto)
  let _ = @fs.remove_dir_all(dir)
}

///|
test "offline-replica repair plans a learner on a healthy node and cancels only repair moves" {
  let a = "127.0.0.1:1"
  let b = "127.0.0.1:2"
  let c = "127.0.0.1:3"
  // a is not in the online table any more: its replicas are offline
  let table = balance_table([b, c])
  let dir = "/tmp/moonflux-repair-test"
  let _ = @fs.remove_dir_all(dir)
  let _ = @fs.mkdirs(dir)
  let state = balance_state(
    [balance_rs("events", 0, b, [a, b]), balance_rs("events", 1, b, [a, b])],
    dir,
  )
  let plan = state.plan_repair(table, "", 8)
  assert_eq(plan.length(), 2)
  assert_eq(plan[0], ("events", 0, a, c))
  assert_eq(plan[1], ("events", 1, a, c))
  let (started, applied) = state.start_repair(table, "", 1)
  assert_eq(started, 1)
  assert_eq(applied.length(), 1)
  assert_eq(state.repair_pending(), 1)
  assert_true(state.migrations[0].repair)
  // an automatic balance migration is not withdrawn by repair cancel
  state.migrations.push(ReplicaMigration::{
    topic: "other",
    partition: 0,
    from: b,
    to: c,
    auto: true,
    retire: false,
    repair: false,
  })
  let removed = state.cancel_repair()
  assert_eq(removed, 1)
  assert_eq(state.repair_pending(), 0)
  assert_eq(state.migrations.length(), 1)
  assert_true(state.migrations[0].auto)
  assert_true(!state.migrations[0].repair)
  let _ = @fs.remove_dir_all(dir)
}
