// SPDX-License-Identifier: Apache-2.0
// apps/moonflux/audit.mbt (P21): the security audit log.
//
// One JSON line per security-relevant event — authentication outcomes,
// permission denials, topic lifecycle — appended to
// `<data-dir>/audit.log`. This is the stream an operator (or a SIEM)
// replays when the question is "who did what to my cluster", so it is
// deliberately NOT the record stream and deliberately NOT per-record:
// denials and auth events are state transitions, and auditing every
// produce would be a denial-of-service on the auditor.
//
// Two disciplines bind every writer here:
//   * credentials never enter the log — P12's gate greps for them
//   * a write that fails is announced on stderr; an audit log that
//     silently stops is worse than no audit log

///|
fn audit_path(data_dir : String) -> String {
  "\{data_dir}/audit.log"
}

///|
/// Appends one audit line. The fields arrive pre-formatted as a JSON
/// object body; the timestamp is added here so every line carries the
/// same clock discipline.
///
/// The write is deliberately **not fsynced**: audit lines land in the
/// kernel's page cache and survive a process kill (the threat that
/// matters — an operator deleting evidence), while an fsync per event
/// would run on the event loop and stretch its worst round by the
/// disk's latency — the same loop-length discipline P13 taught (a
/// stalled loop delays TLS handshakes, and a stalled handshake is how
/// replication links die). A power cut may lose the tail of this log;
/// the node's own stdout log has the same trade-off.
fn audit_line(data_dir : String, fields : String) -> Unit {
  let line = "{\"ts\":\{@env.now().reinterpret_as_int64()},\{fields}}\n"
  let file = match @fs.File::open_append(audit_path(data_dir)) {
    Ok(file) => file
    Err(e) => {
      warn("audit: cannot open \{audit_path(data_dir)}: \{e}")
      return
    }
  }
  let _ = file.write_all(@utf8.encode(line[0:line.length()]))
  let _ = file.close()
}

///|
/// An authentication outcome. `user` is the credential NAME the token
/// resolves to (or absent when nothing matched) — never the token.
fn audit_auth(
  data_dir : String,
  user : String?,
  decision : String,
  reason : String,
) -> Unit {
  let user = match user {
    Some(user) => "\"user\":\"\{user}\","
    None => ""
  }
  audit_line(
    data_dir,
    "\"event\":\"auth\",\{user}\"decision\":\"\{decision}\",\"reason\":\"\{reason}\"",
  )
}

///|
/// A permission denial (role table or per-topic grant).
fn audit_deny(
  data_dir : String,
  user : String,
  role : String,
  cmd : Int32,
  topic : String?,
  reason : String,
) -> Unit {
  let topic = match topic {
    Some(topic) => "\"topic\":\"\{topic}\","
    None => ""
  }
  audit_line(
    data_dir,
    "\"event\":\"deny\",\"user\":\"\{user}\",\"role\":\"\{role}\",\"cmd\":\{cmd},\{topic}\"decision\":\"deny\",\"reason\":\"\{reason}\"",
  )
}

///|
/// The same denial record for a consumer-group boundary. The field is named
/// `group`, not `topic`: a consumer group is not a log, and an operator
/// reading the audit trail should not have to guess which namespace was
/// touched.
fn audit_deny_group(
  data_dir : String,
  user : String,
  role : String,
  cmd : Int32,
  group : String,
  reason : String,
) -> Unit {
  audit_line(
    data_dir,
    "\"event\":\"deny\",\"user\":\"\{user}\",\"role\":\"\{role}\",\"cmd\":\{cmd},\"group\":\"\{group}\",\"decision\":\"deny\",\"reason\":\"\{reason}\"",
  )
}

///|
/// The same denial record for a group-member boundary: `member` is the id the
/// credential tried to act as, `group` the group whose namespace it fell in.
fn audit_deny_member(
  data_dir : String,
  user : String,
  role : String,
  cmd : Int32,
  group : String,
  member : String,
  reason : String,
) -> Unit {
  audit_line(
    data_dir,
    "\"event\":\"deny\",\"user\":\"\{user}\",\"role\":\"\{role}\",\"cmd\":\{cmd},\"group\":\"\{group}\",\"member\":\"\{member}\",\"decision\":\"deny\",\"reason\":\"\{reason}\"",
  )
}

///|
/// The same denial record for a run boundary. `run` is the run id the
/// credential claimed; the reason names both the id and its task.
fn audit_deny_run(
  data_dir : String,
  user : String,
  role : String,
  cmd : Int32,
  run : String,
  reason : String,
) -> Unit {
  audit_line(
    data_dir,
    "\"event\":\"deny\",\"user\":\"\{user}\",\"role\":\"\{role}\",\"cmd\":\{cmd},\"run\":\"\{run}\",\"decision\":\"deny\",\"reason\":\"\{reason}\"",
  )
}

///|
/// The same denial record for a scheduled-task boundary (task start/stop and
/// the schedule list use the tenant's run prefix as their task namespace).
fn audit_deny_task(
  data_dir : String,
  user : String,
  role : String,
  cmd : Int32,
  task : String,
  reason : String,
) -> Unit {
  audit_line(
    data_dir,
    "\"event\":\"deny\",\"user\":\"\{user}\",\"role\":\"\{role}\",\"cmd\":\{cmd},\"task\":\"\{task}\",\"decision\":\"deny\",\"reason\":\"\{reason}\"",
  )
}

///|
/// The denial record for the cluster-wide task-set document. `scope` names the
/// resource so a tenant-bound operator can see that this was not a per-task
/// prefix check but the global task set.
fn audit_deny_task_set(
  data_dir : String,
  user : String,
  role : String,
  cmd : Int32,
  action : String,
  reason : String,
) -> Unit {
  audit_line(
    data_dir,
    "\"event\":\"deny\",\"user\":\"\{user}\",\"role\":\"\{role}\",\"cmd\":\{cmd},\"scope\":\"cluster-task-set\",\"action\":\"\{action}\",\"decision\":\"deny\",\"reason\":\"\{reason}\"",
  )
}

///|
/// The denial record for the node-level function-set assets, which are shared
/// by every tenant on that node just like the cluster task set.
fn audit_deny_function_set(
  data_dir : String,
  user : String,
  role : String,
  cmd : Int32,
  action : String,
  reason : String,
) -> Unit {
  audit_line(
    data_dir,
    "\"event\":\"deny\",\"user\":\"\{user}\",\"role\":\"\{role}\",\"cmd\":\{cmd},\"scope\":\"function-set\",\"action\":\"\{action}\",\"decision\":\"deny\",\"reason\":\"\{reason}\"",
  )
}

///|
/// A topic lifecycle event (create/delete) — the declarations an
/// operator would want on the incident timeline.
fn audit_topic(
  data_dir : String,
  user : String?,
  topic : String,
  action : String,
) -> Unit {
  let user = match user {
    Some(user) => "\"user\":\"\{user}\","
    None => ""
  }
  audit_line(
    data_dir,
    "\"event\":\"topic\",\"user\":\"\{user}\",\"topic\":\"\{topic}\",\"action\":\"\{action}\"",
  )
}

///|
/// Whether the (optional) identity's tenant prefix covers `topic`. Trusted
/// mode (no identity) and a tenant without a prefix allow everything; the
/// role/grants gates still decide the rest.
fn tenant_topic_allowed(identity : @auth.Identity?, topic : String) -> Bool {
  match identity {
    None => true
    Some(identity) => @auth.tenant_allows_topic(identity, topic)
  }
}

///|
/// Whether the (optional) identity's tenant group prefix covers `group`.
fn tenant_group_allowed(identity : @auth.Identity?, group : String) -> Bool {
  match identity {
    None => true
    Some(identity) => @auth.tenant_allows_group(identity, group)
  }
}

///|
/// The tenant-scope check for topic metadata commands (create/delete). It is
/// separate from `authorize_data_command` on purpose: those commands are
/// governed by the role table, and grants are data-plane narrowing — the
/// tenant prefix is the one tenant boundary that must also cover metadata.

///|
/// The tenant topic-count quota. A tenant that declared max_topics may create
/// a topic only while fewer than max_topics declared topics match its
/// topic_prefix. The quota is read from auth.json at call time like the other
/// tenant caps, and a missing/unreadable auth file means no cap here (auth
/// itself reports startup errors). Topic deletion releases the slot because
/// the count is over the declared store, not a persistent counter.
fn authorize_tenant_topic_quota(
  identity : @auth.Identity?,
  data_dir : String,
  topic : String,
  store : MetadataStore,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  match identity {
    None => Ok(())
    Some(identity) =>
      if identity.tenant_prefix.length() == 0 {
        Ok(())
      } else {
        let cap = tenant_topic_cap(
          data_dir,
          identity.tenant,
          identity.tenant_prefix,
        )
        if cap <= 0 {
          Ok(())
        } else {
          let declared = match list_topics(store) {
            Ok(topics) => topics
            Err(_) => []
          }
          let mut count = 0
          for entry in declared {
            if entry.name.starts_with(identity.tenant_prefix) {
              count += 1
            }
          }
          if count >= cap {
            let message = "tenant \{identity.tenant} topic quota reached (max_topics=\{cap}); delete a topic in prefix \{identity.tenant_prefix} first"
            audit_deny(
              data_dir,
              identity.name,
              @auth.role_name(identity.role),
              cmd,
              Some(topic),
              message,
            )
            Err((@client.ERR_FORBIDDEN, message))
          } else {
            Ok(())
          }
        }
      }
  }
}

///|
/// The tenant total-partition quota. The store's existing declared partitions
/// in the identity's topic_prefix are summed (subtracting the target topic's
/// old count when it already exists, so topic alter is judged on the new
/// total); requested is the topic's new total partition count. A positive
/// max_partitions cap rejects with code 10 and an audit record. Topic deletion
/// releases capacity; the count is always read from the declared store.
fn authorize_tenant_partition_quota(
  identity : @auth.Identity?,
  data_dir : String,
  topic : String,
  requested : Int32,
  store : MetadataStore,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  match identity {
    None => Ok(())
    Some(identity) =>
      if identity.tenant_prefix.length() == 0 {
        Ok(())
      } else {
        let cap = tenant_partition_cap(
          data_dir,
          identity.tenant,
          identity.tenant_prefix,
        )
        if cap <= 0 {
          Ok(())
        } else {
          let declared = match list_topics(store) {
            Ok(topics) => topics
            Err(_) => []
          }
          let mut total = 0
          let mut existing = 0
          for entry in declared {
            if entry.name.starts_with(identity.tenant_prefix) {
              total += entry.partitions
              if entry.name == topic {
                existing = entry.partitions
              }
            }
          }
          let proposed = total - existing + requested
          if proposed > cap {
            let message = "tenant \{identity.tenant} partition quota reached (max_partitions=\{cap}): \{proposed} would exceed it; delete a topic in prefix \{identity.tenant_prefix} first"
            audit_deny(
              data_dir,
              identity.name,
              @auth.role_name(identity.role),
              cmd,
              Some(topic),
              message,
            )
            Err((@client.ERR_FORBIDDEN, message))
          } else {
            Ok(())
          }
        }
      }
  }
}

///|
/// Topic creation's full tenant quota check: max_topics (existing count at
/// cap) then max_partitions (requested partitions added to the prefix total).
fn authorize_tenant_topic_creation(
  identity : @auth.Identity?,
  data_dir : String,
  topic : String,
  partitions : Int32,
  store : MetadataStore,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  match authorize_tenant_topic_quota(identity, data_dir, topic, store, cmd) {
    Err(e) => Err(e)
    Ok(_) =>
      authorize_tenant_partition_quota(
        identity, data_dir, topic, partitions, store, cmd,
      )
  }
}

///|
/// Topic alter's tenant check: the topic-prefix boundary, then the total
/// partition quota on the new partition count (replacing the old count of the
/// same topic in the prefix total).
fn authorize_tenant_topic_change(
  identity : @auth.Identity?,
  data_dir : String,
  topic : String,
  partitions : Int32,
  store : MetadataStore,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  match authorize_tenant_topic(identity, data_dir, topic, cmd) {
    Err(e) => Err(e)
    Ok(_) =>
      authorize_tenant_partition_quota(
        identity, data_dir, topic, partitions, store, cmd,
      )
  }
}

///|
/// The tenant boundary for group member ids. Runs after the group-name check
/// and before the group registry is touched. Empty member_prefix keeps the old
/// shared namespace; non-empty requires every member id — join, heartbeat,
/// leave and commit — to start with it.
fn authorize_tenant_member(
  identity : @auth.Identity?,
  data_dir : String,
  group : String,
  member : String,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  match identity {
    None => Ok(())
    Some(identity) =>
      if @auth.tenant_allows_member(identity, member) {
        Ok(())
      } else {
        let message = "\{identity.name} (\{@auth.role_name(identity.role)}) may not act as group member \{member} of \{group}: it is outside tenant \{identity.tenant} (member prefix \{identity.member_prefix})"
        audit_deny_member(
          data_dir,
          identity.name,
          @auth.role_name(identity.role),
          cmd,
          group,
          member,
          message,
        )
        Err((@client.ERR_FORBIDDEN, message))
      }
  }
}

///|
fn authorize_tenant_topic(
  identity : @auth.Identity?,
  data_dir : String,
  topic : String,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  match identity {
    None => Ok(())
    Some(identity) =>
      if @auth.tenant_allows_topic(identity, topic) {
        Ok(())
      } else {
        let message = "\{identity.name} (\{@auth.role_name(identity.role)}) may not touch topic \{topic}: it is outside tenant \{identity.tenant} (topic prefix \{identity.tenant_prefix})"
        audit_deny(
          data_dir,
          identity.name,
          @auth.role_name(identity.role),
          cmd,
          Some(topic),
          message,
        )
        Err((@client.ERR_FORBIDDEN, message))
      }
  }
}

///|
/// The tenant boundary for consumer-group verbs. It runs before the group
/// registry is touched, so a group name outside the prefix is a denial even
/// when the group does not exist — the existence of another tenant's group
/// is not something a scoped credential may probe.
fn authorize_tenant_group(
  identity : @auth.Identity?,
  data_dir : String,
  group : String,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  match identity {
    None => Ok(())
    Some(identity) =>
      if @auth.tenant_allows_group(identity, group) {
        Ok(())
      } else {
        let message = "\{identity.name} (\{@auth.role_name(identity.role)}) may not use consumer group \{group}: it is outside tenant \{identity.tenant} (group prefix \{identity.group_prefix})"
        audit_deny_group(
          data_dir,
          identity.name,
          @auth.role_name(identity.role),
          cmd,
          group,
          message,
        )
        Err((@client.ERR_FORBIDDEN, message))
      }
  }
}

///|
/// Whether a run row is inside the optional tenant run boundary. A runner
/// that serves every tenant uses an unscoped Node credential; a Node
/// credential explicitly bound to a tenant is scoped like any other.
fn tenant_run_allowed(
  identity : @auth.Identity?,
  run_id : String,
  task : String,
) -> Bool {
  match identity {
    None => true
    Some(identity) =>
      @auth.tenant_allows_run(identity, run_id) &&
      @auth.tenant_allows_run(identity, task)
  }
}

///|
/// One run row as a reader may see it. The run table also carries the host
/// address and data directory; those are infrastructure details, so a
/// tenant-bound reader sees the row with both blanked. The global root (and
/// an unscoped credential) keeps the full record. This is a read-side
/// boundary: the report path still checks the tenant's run/task prefixes, not
/// these two fields.
fn tenant_visible_run(
  identity : @auth.Identity?,
  record : @client.RunRecord,
) -> @client.RunRecord {
  match identity {
    Some(identity) =>
      if identity.tenant.length() > 0 {
        @client.RunRecord::{
          id: record.id,
          task: record.task,
          revision: record.revision,
          address: "",
          pid: record.pid,
          data_dir: "",
          progress: record.progress,
          stopped: record.stopped,
          state: record.state,
        }
      } else {
        record
      }
    None => record
  }
}

///|
/// The tenant boundary for a run report. The id and task are two independent
/// checks: a matching task cannot smuggle an id from another namespace.
fn authorize_tenant_run(
  identity : @auth.Identity?,
  data_dir : String,
  run_id : String,
  task : String,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  if tenant_run_allowed(identity, run_id, task) {
    return Ok(())
  }
  match identity {
    None => Ok(())
    Some(identity) => {
      let message = "\{identity.name} (\{@auth.role_name(identity.role)}) may not report run \{run_id} (task \{task}): it is outside tenant \{identity.tenant} (run prefix \{identity.run_prefix})"
      audit_deny_run(
        data_dir,
        identity.name,
        @auth.role_name(identity.role),
        cmd,
        run_id,
        message,
      )
      Err((@client.ERR_FORBIDDEN, message))
    }
  }
}

///|
/// Whether a scheduled task row belongs to the identity's optional run-name
/// namespace. The same `run_prefix` that bounds run ids and tasks bounds the
/// scheduling table, because its rows are those task names.
fn tenant_task_allowed(identity : @auth.Identity?, task : String) -> Bool {
  match identity {
    None => true
    Some(identity) => @auth.tenant_allows_run(identity, task)
  }
}

///|
/// The tenant boundary for task start/stop. The task set itself is global;
/// a scoped credential may only flip a prefixed task's enabled bit.
fn authorize_tenant_task(
  identity : @auth.Identity?,
  data_dir : String,
  task : String,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  if tenant_task_allowed(identity, task) {
    return Ok(())
  }
  match identity {
    None => Ok(())
    Some(identity) => {
      let message = "\{identity.name} (\{@auth.role_name(identity.role)}) may not control task \{task}: it is outside tenant \{identity.tenant} (run prefix \{identity.run_prefix})"
      audit_deny_task(
        data_dir,
        identity.name,
        @auth.role_name(identity.role),
        cmd,
        task,
        message,
      )
      Err((@client.ERR_FORBIDDEN, message))
    }
  }
}

///|
/// The global cluster task-set document is not tenant-scoped. A credential
/// bound to a tenant may still read/write its prefixed topics, groups and
/// runs, but only an unscoped root/Node may apply, delete or fetch the
/// cluster-wide task set. This runs before the command arm parses anything.
fn authorize_global_task_set(
  identity : @auth.Identity?,
  data_dir : String,
  cmd : Int32,
  action : String,
) -> Result[Unit, (Int32, String)] {
  match identity {
    None => Ok(())
    Some(identity) =>
      if identity.tenant.length() == 0 {
        Ok(())
      } else {
        let message = "\{identity.name} (\{@auth.role_name(identity.role)}) may not \{action} the global cluster task set: it is a tenant-bound credential (tenant \{identity.tenant}); use an unscoped root or Node"
        audit_deny_task_set(
          data_dir,
          identity.name,
          @auth.role_name(identity.role),
          cmd,
          action,
          message,
        )
        Err((@client.ERR_FORBIDDEN, message))
      }
  }
}

///|
/// The action name carried by a function-set asset command, or None when the
/// command is not one of them. Used by both dispatchers before payload parsing.
fn function_set_global_action(cmd : Int32) -> String? {
  match cmd {
    @client.CMD_FUNCTION_SET_CREATE => Some("create")
    @client.CMD_FUNCTION_SET_LIST => Some("list")
    @client.CMD_FUNCTION_SET_GET => Some("get")
    @client.CMD_FUNCTION_SET_DELETE => Some("delete")
    @client.CMD_FUNCTION_SET_FETCH => Some("fetch")
    _ => None
  }
}

///|
/// Function sets live in a node's metadata store and are shared by every
/// pipeline on that node, so tenant-bound credentials may not manage or fetch
/// them. An unscoped root (create/list/get/delete) or unscoped Node (fetch)
/// keeps the old behaviour.
fn authorize_global_function_set(
  identity : @auth.Identity?,
  data_dir : String,
  cmd : Int32,
  action : String,
) -> Result[Unit, (Int32, String)] {
  match identity {
    None => Ok(())
    Some(identity) =>
      if identity.tenant.length() == 0 {
        Ok(())
      } else {
        let message = "\{identity.name} (\{@auth.role_name(identity.role)}) may not \{action} the global function set: it is a tenant-bound credential (tenant \{identity.tenant}); use an unscoped root or Node"
        audit_deny_function_set(
          data_dir,
          identity.name,
          @auth.role_name(identity.role),
          cmd,
          action,
          message,
        )
        Err((@client.ERR_FORBIDDEN, message))
      }
  }
}

///|
/// The denial record for cluster-wide infrastructure views and placement
/// mutations. `action` names the attempted operation (nodes, drain).
fn audit_deny_cluster_infra(
  data_dir : String,
  user : String,
  role : String,
  cmd : Int32,
  action : String,
  reason : String,
) -> Unit {
  audit_line(
    data_dir,
    "\"event\":\"deny\",\"user\":\"\{user}\",\"role\":\"\{role}\",\"cmd\":\{cmd},\"scope\":\"cluster-view\",\"action\":\"\{action}\",\"decision\":\"deny\",\"reason\":\"\{reason}\"",
  )
}

///|
/// Which cluster-wide infrastructure commands this is, or None for the rest.
fn cluster_infra_action(cmd : Int32) -> String? {
  match cmd {
    @client.CMD_NODES => Some("nodes")
    @client.CMD_NODE_DRAIN => Some("drain")
    @client.CMD_NODE_RETIRE => Some("retire")
    @client.CMD_MOVE_LEADER => Some("move-leader")
    // replica migration reshapes the cluster-wide placement: tenant-bound
    // credentials are refused like the node view and drain.
    @client.CMD_REPLICA_MIGRATE => Some("replica-migrate")
    @client.CMD_CLUSTER_REBALANCE => Some("rebalance")
    @client.CMD_CLUSTER_BALANCE => Some("balance")
    _ => None
  }
}

///|
/// The cluster node view and node drain expose or change placement across
/// every tenant. Only unscoped credentials may use them; the same tenant
/// prefixes that bound topics, groups, runs and tasks do not make a node view
/// tenant-specific.
fn authorize_global_cluster_infra(
  identity : @auth.Identity?,
  data_dir : String,
  cmd : Int32,
  action : String,
) -> Result[Unit, (Int32, String)] {
  match identity {
    None => Ok(())
    Some(identity) =>
      if identity.tenant.length() == 0 {
        Ok(())
      } else {
        let message = "\{identity.name} (\{@auth.role_name(identity.role)}) may not access the global cluster node view or placement (\{action}): it is a tenant-bound credential (tenant \{identity.tenant}); use an unscoped root"
        audit_deny_cluster_infra(
          data_dir,
          identity.name,
          @auth.role_name(identity.role),
          cmd,
          action,
          message,
        )
        Err((@client.ERR_FORBIDDEN, message))
      }
  }
}

///|
/// A tenant-bound Node credential is not a cluster-wide data node. Refuse the
/// Node infrastructure commands (register/heartbeat, replication fetch/ack and
/// proofs, confirm, leader lookup) by name; worker beats and run reports stay
/// governed by their own checks. The decision is made before any payload is
/// parsed, and is audited without credentials.
fn authorize_cluster_node_identity(
  identity : @auth.Identity?,
  data_dir : String,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  match identity {
    None => Ok(())
    Some(identity) =>
      if @auth.tenant_bound_may_issue_node_infrastructure(identity, cmd) {
        Ok(())
      } else {
        let message = "\{identity.name} (\{@auth.role_name(identity.role)}) is bound to tenant \{identity.tenant} and may not issue cluster node infrastructure command \{cmd}; cluster data nodes and replication must use an unbound Node credential"
        audit_deny(
          data_dir,
          identity.name,
          @auth.role_name(identity.role),
          cmd,
          None,
          message,
        )
        Err((@client.ERR_FORBIDDEN, message))
      }
  }
}

///|
/// The topic-level authorization for data commands (P21): the role
/// table ran first (the dispatcher's pre-parse gate); this is the
/// narrower per-topic question. A denial is audited here — once, with
/// the reason, and never with credentials.
fn authorize_data_command(
  identity : @auth.Identity?,
  data_dir : String,
  topic : String,
  write : Bool,
  cmd : Int32,
) -> Result[Unit, (Int32, String)] {
  match identity {
    None => Ok(()) // trusted mode: no credentials configured
    Some(identity) =>
      match @auth.authorize_topic(identity, topic, write~) {
        Ok(_) => Ok(())
        Err(message) => {
          audit_deny(
            data_dir,
            identity.name,
            @auth.role_name(identity.role),
            cmd,
            Some(topic),
            message,
          )
          Err((@client.ERR_FORBIDDEN, message))
        }
      }
  }
}
