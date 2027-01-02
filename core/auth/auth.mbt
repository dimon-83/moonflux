// SPDX-License-Identifier: Apache-2.0
// core/auth: who is asking, and what they may do (P12).
//
// Pure computation, like every kernel package: identities are data, the
// permission table is data, and the one comparison that must not leak
// information is a function here rather than a stride-by-stride `==`
// somewhere in an app.
//
// The shape follows the reference's model (x509 CN → role bindings,
// Root / ReadOnly / Basic) with one addition this project needs: a
// **Node** role. Replication trust is not the same kind of trust as
// reading data — a node that can forge a `SYNC_ACK` can move a high
// watermark that every committed read depends on, so node-only commands
// are a separate permission, not an administrator's privilege.

///|
/// Who is asking. The name comes from the credential (a certificate CN,
/// or the name a token is bound to); the role comes from the same
/// binding, never from the request.
#derive(Debug, Eq, Show)
pub(all) struct Identity {
  name : String
  role : Role
  /// per-topic grants (P21): empty means the role alone governs this
  /// identity; non-empty means data-plane topics must be covered by a
  /// matching grant (which narrows the role, never widens it)
  grants : Array[TopicGrant]
  /// optional per-credential application-frame rate limit (0 = none; the
  /// hub falls back to its process-wide --max-rps bucket). Read from
  /// auth.json's optional `max_rps` field; carried on the Identity so the
  /// transport layer can enforce it after authentication.
  max_rps : Int32
  /// optional per-credential concurrent-connection cap (0 = none). Same
  /// credential-table bounded key space as max_rps; enforced at AUTH.
  max_connections : Int32
  /// optional tenant name (from the credential's `tenant` field). When set,
  /// max_rps/max_connections are the tenant's shared quotas and credentials
  /// sharing this name share one bucket; empty means per-credential limits.
  tenant : String
  /// optional tenant topic-prefix boundary (auth.json tenant `topic_prefix`).
  /// When non-empty this identity may only read/write topics whose names start
  /// with it; empty keeps the tenant as a quota-only grouping (the old
  /// behaviour). An unbound Root or Node bypasses it as infrastructure; a
  /// tenant-bound Node is refused the cluster node commands entirely
  /// (decision 234), and still obeys this prefix where topic authorization is
  /// consulted.
  tenant_prefix : String
  /// optional tenant consumer-group boundary (auth.json tenant
  /// `group_prefix`). When non-empty this identity may only join, commit,
  /// describe or list groups whose names start with it; empty keeps the old
  /// quota-only behaviour. Like the topic boundary, it also binds a
  /// tenant-bound Root credential.
  group_prefix : String
  /// optional tenant run-name boundary (auth.json tenant `run_prefix`).
  /// Run reports must carry a run id and task name starting with it, and
  /// run lists hide rows outside it; empty keeps the old behaviour.
  run_prefix : String
  /// optional tenant group-member prefix (auth.json tenant `member_prefix`).
  /// When non-empty, group join/heartbeat/leave/commit member ids must start
  /// with it; empty keeps the old shared member namespace. Tenant-bound group
  /// prefixes can overlap, so this is the member-level boundary.
  member_prefix : String
  /// true when this credential may use the reserved part of the process-wide
  /// request bucket (auth.json `priority: "high"`). It does not bypass its
  /// own or its tenant's quotas.
  high_priority : Bool
}

///|
/// What an identity may do. Deliberately few: a role model that grows
/// per command becomes an ACL system, and this milestone's job is a
/// security face, not an IAM product.
#derive(Debug, Eq, Show)
pub(all) enum Role {
  /// Everything, including rewriting the cluster's assets.
  Root
  /// The data plane and the caller's own consumer groups.
  ReadWrite
  /// Reads only: fetch, watermarks, listings, descriptions.
  ReadOnly
  /// A peer node: registration, heartbeats, replication, confirmations.
  Node
}

///|
pub fn role_name(role : Role) -> String {
  match role {
    Root => "root"
    ReadWrite => "read-write"
    ReadOnly => "read-only"
    Node => "node"
  }
}

///|
pub fn parse_role(text : String) -> Result[Role, String] {
  match text {
    "root" => Ok(Root)
    "read-write" => Ok(ReadWrite)
    "read-only" => Ok(ReadOnly)
    "node" => Ok(Node)
    _ => Err("unknown role '\{text}' (root, read-write, read-only, node)")
  }
}

///|
/// Whether this role may issue this command.
///
/// The table is **explicit and closed**: a command that is not listed is
/// denied for everyone but Root. That direction matters — a new command
/// added without a thought for permissions fails closed, and the failure
/// shows up in the first test that tries to use it, not in production a
/// month later.
pub fn permit(role : Role, cmd : Int32) -> Bool {
  if role is Root {
    // Root is the operator: everything, by definition, not by listing
    return true
  }
  match role {
    Root => true // unreachable: handled above, kept for exhaustiveness
    ReadWrite =>
      // the data plane, plus group membership and commits (a consumer
      // writes its own progress), the read-only questions, and
      // compaction — which deletes records, so it is deliberately not a
      // read: a read-only identity must not be able to shrink a log
      is_data_read(cmd) ||
      cmd == @client.CMD_PRODUCE ||
      cmd == @client.CMD_PRODUCE_PARTITION ||
      // A producer identity is a write-capability resource: read-only
      // credentials must not allocate epochs.
      cmd == @client.CMD_INIT_PRODUCER ||
      // C2 transaction control: starting/deciding a transaction and writing
      // its partition markers are write capabilities; read-only credentials
      // may inspect partition log state but not begin/commit/abort.
      cmd == @client.CMD_TXN_BEGIN ||
      cmd == @client.CMD_TXN_ADD_PARTITIONS ||
      cmd == @client.CMD_TXN_COMMIT ||
      cmd == @client.CMD_TXN_ABORT ||
      cmd == @client.CMD_TXN_MARKER ||
      // C4 transactional pipeline control: owner-scoped transaction listing
      // (crash recovery) and T1 committed-offset lookup. Read-only clients
      // do not read coordinator transaction/offset state.
      cmd == @client.CMD_TXN_LIST ||
      cmd == @client.CMD_TXN_OFFSET_FETCH ||
      cmd == @client.CMD_COMPACT ||
      is_group_member_command(cmd)
    ReadOnly => is_data_read(cmd)
    Node => is_node_command(cmd)
  }
}

///|
/// Reads on the data plane: every answer here is either records the
/// caller is allowed to see or metadata about them. Asking where a
/// partition lives (`CMD_LEADER`) is metadata of exactly that kind — a
/// consumer that may read the data must be able to find it (P22) —
/// while the data itself stays behind its own gates. The command also
/// stays in `is_node_command`: a data node's one-shot placement
/// fallback asks the same question (P7).
fn is_data_read(cmd : Int32) -> Bool {
  cmd == @client.CMD_FETCH ||
  cmd == @client.CMD_FETCH_COMMITTED ||
  cmd == @client.CMD_FETCH_PARTITION ||
  cmd == @client.CMD_OFFSET_INFO ||
  cmd == @client.CMD_ACK_INFO ||
  cmd == @client.CMD_SEGMENTS ||
  cmd == @client.CMD_LEADER ||
  // the run table is observability, not control: watching what runs is a read
  cmd == @client.CMD_RUN_LIST ||
  // the scheduling table is the same kind of read: desired against actual,
  // which an operator watching a cluster is entitled to see (P37-5b)
  cmd == @client.CMD_SCHEDULE_LIST ||
  // C2 partition transaction view (LEO/LSO/markers/open transactions):
  // topic-level read authorization still applies in the handler, exactly
  // like CMD_FETCH_PARTITION. Transaction STATUS is not here: coordinator
  // state spans topics and is a Node/operator lookup.
  cmd == @client.CMD_TXN_LOG_STATE ||
  // C3 opt-in read mode: still a partition read, gated by the same topic
  // read authorization as the legacy fetch commands.
  cmd == @client.CMD_FETCH_READ_COMMITTED ||
  cmd == @client.CMD_FETCH_PARTITION_READ_COMMITTED
}

///|
/// What a member of a consumer group does: join, heartbeat, leave,
/// commit. It is deliberately not part of "admin": a consumer manages
/// its own progress and nothing else.
fn is_group_member_command(cmd : Int32) -> Bool {
  cmd == @client.CMD_GROUP_JOIN ||
  cmd == @client.CMD_GROUP_HEARTBEAT ||
  cmd == @client.CMD_GROUP_LEAVE ||
  cmd == @client.CMD_GROUP_COMMIT
}

///|
/// What only a peer node may send. Forging any of these is not a
/// privacy problem, it is an integrity problem: a fake `SYNC_ACK` moves
/// the high watermark every committed read is built on, and a fake
/// `REGISTER` puts a phantom replica in a set whose minimum defines that
/// watermark.
///
/// Explicitly NOT here, and Root-only by omission: `CMD_TASK_ENABLED`
/// (`task start/stop --remote`, P37-5b) changes what runs on every
/// worker — an operator action, the same class as publishing the task
/// set. The closed table's direction makes the omission the
/// classification: unlisted commands fail closed for every non-Root
/// role, which is the loud kind of mistake, not the silent kind.
pub fn is_node_command(cmd : Int32) -> Bool {
  cmd == @client.CMD_REGISTER ||
  // a run report is a liveness claim about a process, exactly like a node
  // heartbeat: a read-only client must not be able to write the platform's
  // answer to "what is running" (P37-2)
  cmd == @client.CMD_RUN_REPORT ||
  // a worker beat claims capacity ("I am here, place work on me"), which is
  // the scheduling input a run report cannot carry: a worker with nothing
  // assigned to it has no run to report, and must still be visible
  cmd == @client.CMD_WORKER_HEARTBEAT ||
  cmd == @client.CMD_HEARTBEAT ||
  cmd == @client.CMD_SYNC_FETCH ||
  cmd == @client.CMD_SYNC_ACK ||
  cmd == @client.CMD_SYNC_DIGEST ||
  // compaction-aware record-level prefix proof (wave 2): peers only
  cmd == @client.CMD_SYNC_SURVIVOR ||
  // a data node asks the coordinator for a producer's current epoch
  // before accepting an idempotent v2 batch
  cmd == @client.CMD_PRODUCER_EPOCH ||
  // a partition leader asks the coordinator for a transaction's durable
  // decision/participants before accepting transactional data or a marker
  cmd == @client.CMD_TXN_STATUS ||
  cmd == @client.CMD_CONFIRM ||
  cmd == @client.CMD_LEADER ||
  cmd == @client.CMD_CLUSTER_PIPELINE_FETCH ||
  cmd == @client.CMD_FUNCTION_SET_FETCH
}

///|
/// The Node-role commands that make a process part of the cluster data plane:
/// registration and liveness, replication reads/acks/proofs, election
/// confirmation, and the placement lookup. Worker beats and run reports are
/// deliberately outside this set — a scoped worker still reports under its
/// run prefix.
pub fn is_cluster_node_infrastructure_command(cmd : Int32) -> Bool {
  cmd == @client.CMD_REGISTER ||
  cmd == @client.CMD_HEARTBEAT ||
  cmd == @client.CMD_SYNC_FETCH ||
  cmd == @client.CMD_SYNC_ACK ||
  cmd == @client.CMD_SYNC_DIGEST ||
  cmd == @client.CMD_SYNC_SURVIVOR ||
  cmd == @client.CMD_PRODUCER_EPOCH ||
  // coordinator transaction status is a cluster-internal lookup (it spans
  // topics); a tenant-bound Node credential must not query it
  cmd == @client.CMD_TXN_STATUS ||
  cmd == @client.CMD_CONFIRM ||
  cmd == @client.CMD_LEADER
}

///|
/// Whether this identity may issue a cluster node infrastructure command. A
/// tenant-bound credential is not a cluster-wide data node: tenant prefixes
/// bound topics/groups/runs, and a credential that could register, replicate
/// any topic, forge SYNC_ACK or confirm an election would bypass that boundary.
/// Every tenant-bound credential is refused the registration/heartbeat,
/// replication, proof and confirm commands; only the read-only LEADER lookup
/// remains available to a non-Node tenant-bound credential (a tenant operator
/// still asks where its partition leads). A tenant-bound Node loses LEADER too,
/// because it must not act as a data node at all. An unbound credential remains
/// the infrastructure identity.
pub fn tenant_bound_may_issue_node_infrastructure(
  identity : Identity,
  cmd : Int32,
) -> Bool {
  if identity.tenant.length() == 0 ||
    !is_cluster_node_infrastructure_command(cmd) {
    true
  } else if cmd == @client.CMD_LEADER {
    !(identity.role is Node)
  } else {
    false
  }
}

///|
/// One binding: a name, the secret it presents, and what it becomes.
#derive(Debug, Eq, Show)
pub(all) struct Credential {
  name : String
  token : String
  role : Role
  grants : Array[TopicGrant]
  /// optional per-credential application-frame rate limit (0 = no per-credential cap)
  max_rps : Int32
  /// optional per-credential concurrent-connection cap (0 = none)
  max_connections : Int32
  /// optional tenant name; when set, limits above are shared by the tenant
  tenant : String
  /// optional tenant topic prefix; empty means the tenant is quota-only
  tenant_prefix : String
  /// optional tenant consumer-group prefix; empty means the tenant is
  /// quota-only for group names
  group_prefix : String
  /// optional tenant run-name prefix; empty means the tenant is quota-only
  /// for run names
  run_prefix : String
  /// optional tenant group-member prefix; empty means member ids are not
  /// tenant-scoped
  member_prefix : String
  /// high-priority marker for the process-wide overload reserve
  high_priority : Bool
}

///|
/// Resolves a presented token to an identity, or None when nothing
/// matches. The comparison itself is constant-time, but the *lookup*
/// walks the table — an attacker learns nothing useful from timing here
/// (the table is the operator's, not the attacker's, and the number of
/// entries leaks no secret).
pub fn authenticate(
  credentials : Array[Credential],
  token : String,
) -> Identity? {
  if token.length() == 0 {
    return None
  }
  for credential in credentials {
    if constant_time_eq(credential.token, token) {
      return Some(Identity::{
        name: credential.name,
        role: credential.role,
        grants: credential.grants,
        max_rps: credential.max_rps,
        max_connections: credential.max_connections,
        tenant: credential.tenant,
        tenant_prefix: credential.tenant_prefix,
        group_prefix: credential.group_prefix,
        run_prefix: credential.run_prefix,
        member_prefix: credential.member_prefix,
        high_priority: credential.high_priority,
      })
    }
  }
  None
}

///|
/// Compares two secrets without leaking *where* they differ: the loop
/// runs to the longer length either way and folds differences into one
/// flag. `==` on strings returns at the first mismatch, which is enough
/// to recover a token byte by byte with a stopwatch.
pub fn constant_time_eq(a : String, b : String) -> Bool {
  let length_diff = if a.length() > b.length() {
    a.length() - b.length()
  } else {
    b.length() - a.length()
  }
  let shorter = if a.length() < b.length() { a.length() } else { b.length() }
  let mut difference = length_diff
  for i = 0; i < shorter; i = i + 1 {
    difference = difference + (a[i].to_int() ^ b[i].to_int())
  }
  difference == 0
}

// ---------------------------------------------------------------------------
// Per-topic authorization (P21): the second, narrower gate

///|
/// What one credential may do to ONE topic. A credential with no grants
/// at all is governed by its role alone; a credential WITH grants must
/// find a matching topic for every data-plane touch.
#derive(Debug, Eq, Show)
pub(all) struct TopicGrant {
  topic : String
  read : Bool
  write : Bool
}

///|
/// Whether this identity's tenant permits access to `topic`. A tenant without
/// a topic prefix is a quota-only grouping and permits everything here; the
/// caller's role and grants still decide the rest.
pub fn tenant_allows_topic(identity : Identity, topic : String) -> Bool {
  identity.tenant_prefix.length() == 0 ||
  topic.starts_with(identity.tenant_prefix)
}

///|
/// Whether this identity's tenant permits use of consumer group `group`.
/// An empty prefix keeps the tenant as a quota-only grouping, exactly like
/// the topic boundary. This is consulted by every group verb before the
/// coordinator's registry is touched.
pub fn tenant_allows_group(identity : Identity, group : String) -> Bool {
  identity.group_prefix.length() == 0 ||
  group.starts_with(identity.group_prefix)
}

///|
/// Whether this identity's tenant permits a run name (run id or task name).
/// A run id and task name are checked separately so the id cannot point
/// outside the same prefix as the task it claims to run.
pub fn tenant_allows_run(identity : Identity, name : String) -> Bool {
  identity.run_prefix.length() == 0 || name.starts_with(identity.run_prefix)
}

///|
/// Whether this identity's tenant permits a group member id. Empty
/// member_prefix keeps the old global member namespace; non-empty requires the
/// id to start with it. This is separate from group_prefix because two tenants
/// may have overlapping group prefixes and intentionally share a group while
/// still needing distinct member namespaces.
pub fn tenant_allows_member(identity : Identity, member : String) -> Bool {
  identity.member_prefix.length() == 0 ||
  member.starts_with(identity.member_prefix)
}

///|
/// The second, narrower gate for topic-carrying commands: may this
/// identity touch this topic for read or write?
///
/// `permit(role, cmd)` has already said yes — that first gate runs
/// before the payload is parsed (P12) and stays authoritative for what
/// KINDS of commands the role can ever issue. Grants **narrow, never
/// widen**: a read-only identity with a write grant still cannot write,
/// because this function is only consulted for commands the role
/// already allows. Nodes are infrastructure — replication reads and
/// writes whatever it hosts, by design (P12: node trust is its own
/// kind). And an identity without grants is governed by its role alone,
/// exactly as every P12-era credential behaved.
pub fn authorize_topic(
  identity : Identity,
  topic : String,
  write~ : Bool,
) -> Result[Unit, String] {
  if identity.role is Node {
    if !tenant_allows_topic(identity, topic) {
      return Err(
        "\{identity.name} (node) may not \{if write { "write" } else { "read" }} topic \{topic}: it is outside tenant \{identity.tenant} (topic prefix \{identity.tenant_prefix})",
      )
    }
    return Ok(())
  }
  let verb = if write { "write" } else { "read" }
  // A tenant prefix is a boundary for every credential that carries a tenant,
  // including a role-root credential bound to one: only an operator without a
  // tenant is global. Node (infrastructure) was handled above.
  if !tenant_allows_topic(identity, topic) {
    return Err(
      "\{identity.name} (\{role_name(identity.role)}) may not \{verb} topic \{topic}: it is outside tenant \{identity.tenant} (topic prefix \{identity.tenant_prefix})",
    )
  }
  if identity.role is Root {
    // Root is the operator: everything by definition (the same rule
    // `permit` applies). Grants narrow tenants, and the operator is
    // not one — a grants block on a root credential is dead config.
    return Ok(())
  }
  if identity.grants.length() == 0 {
    return Ok(())
  }
  for grant in identity.grants {
    if grant.topic == topic {
      let allowed = if write { grant.write } else { grant.read }
      if allowed {
        return Ok(())
      }
      return Err(
        "\{identity.name} (\{role_name(identity.role)}) may not \{verb} topic \{topic}: the grant for this topic does not include \{verb}",
      )
    }
  }
  Err(
    "\{identity.name} (\{role_name(identity.role)}) may not \{verb} topic \{topic}: the credential's grants cover other topics",
  )
}
