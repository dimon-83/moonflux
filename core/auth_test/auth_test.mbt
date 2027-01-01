// SPDX-License-Identifier: Apache-2.0
// The rules under test are the ones that decide who may move a high
// watermark and who may only read. A wrong answer here is not a bug in
// a feature; it is the absence of one.

///|
fn cred(name : String, token : String, role : @auth.Role) -> @auth.Credential {
  @auth.Credential::{
    name,
    token,
    role,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
}

///|
test "roles resolve from tokens, and nothing else does" {
  let table = [
    cred("operator", "s3cret-root", @auth.Root),
    cred("app", "s3cret-app", @auth.ReadWrite),
    cred("dash", "s3cret-dash", @auth.ReadOnly),
    cred("spu-b", "s3cret-node", @auth.Node),
  ]
  assert_eq(
    @auth.authenticate(table, "s3cret-app"),
    Some(@auth.Identity::{
      name: "app",
      role: ReadWrite,
      grants: [],
      max_rps: 0,
      max_connections: 0,
      tenant: "",
      tenant_prefix: "",
      group_prefix: "",
      run_prefix: "",
      member_prefix: "",
      high_priority: false,
    }),
  )
  assert_eq(@auth.authenticate(table, "wrong"), None)
  assert_eq(@auth.authenticate(table, ""), None)
  // a table with no entries authenticates nobody — "no credentials
  // configured" must never mean "everyone is welcome"
  assert_eq(@auth.authenticate([], "s3cret-root"), None)
}

///|
test "the permission table is closed: unlisted commands fail closed" {
  // reads: every role that can read, can read the same things —
  // including the "where does this partition live" question (P22): a
  // consumer that may read the data must be able to find it, and a
  // node's placement fallback keeps working (it stays in
  // is_node_command too)
  let reads = [
    @client.CMD_FETCH,
    @client.CMD_FETCH_COMMITTED,
    @client.CMD_FETCH_PARTITION,
    @client.CMD_OFFSET_INFO,
    @client.CMD_SEGMENTS,
    @client.CMD_LEADER,
  ]
  for cmd in reads {
    // 9001 stands in for "a command someone adds next year"
    assert_true(@auth.permit(Root, cmd))
    assert_true(@auth.permit(ReadWrite, cmd))
    assert_true(@auth.permit(ReadOnly, cmd))
  }
  assert_true(@auth.permit(Node, @client.CMD_LEADER))
  // writes: root and read-write, never read-only
  let writes = [
    @client.CMD_PRODUCE,
    @client.CMD_PRODUCE_PARTITION,
    // allocating/advancing producer epochs is a write capability
    @client.CMD_INIT_PRODUCER,
    // compaction deletes records: it is a write, not a read, and a
    // read-only identity must not be able to shrink a log
    @client.CMD_COMPACT,
  ]
  for cmd in writes {
    assert_true(@auth.permit(Root, cmd))
    assert_true(@auth.permit(ReadWrite, cmd))
    assert_true(!@auth.permit(ReadOnly, cmd))
    assert_true(!@auth.permit(Node, cmd))
  }
  // the control-plane's assets: root only
  let admin = [
    @client.CMD_TOPIC_CREATE,
    @client.CMD_TOPIC_DELETE,
    @client.CMD_FUNCTION_SET_CREATE,
    @client.CMD_FUNCTION_SET_DELETE,
    @client.CMD_CLUSTER_PIPELINE_APPLY,
  ]
  for cmd in admin {
    assert_true(@auth.permit(Root, cmd))
    assert_true(!@auth.permit(ReadWrite, cmd))
    assert_true(!@auth.permit(ReadOnly, cmd))
    assert_true(!@auth.permit(Node, cmd))
  }
  // and the closed direction: an unknown command is denied for every
  // non-root role, so forgetting to classify a new one is a denial that
  // a test notices, not an open door nobody notices
  let non_root : Array[@auth.Role] = [ReadWrite, ReadOnly, Node]
  for role in non_root {
    assert_true(!@auth.permit(role, 9001))
  }
  assert_true(@auth.permit(Root, 9001))
}

///|
test "node commands are node-only: forging a watermark is not a privilege" {
  // these are the ones whose forgery is an integrity problem, not a
  // privacy one: SYNC_ACK moves the high watermark, REGISTER puts a
  // phantom replica into the set whose minimum defines it
  let node_only = [
    @client.CMD_REGISTER,
    @client.CMD_HEARTBEAT,
    @client.CMD_SYNC_FETCH,
    @client.CMD_SYNC_ACK,
    @client.CMD_SYNC_DIGEST,
    @client.CMD_PRODUCER_EPOCH,
    @client.CMD_CONFIRM,
  ]
  for cmd in node_only {
    assert_true(@auth.permit(Node, cmd))
    assert_true(!@auth.permit(ReadWrite, cmd))
    assert_true(!@auth.permit(ReadOnly, cmd))
    // even read-write must not be able to ack a position it does not hold
  }
  // a consumer's own group is not an admin privilege either
  assert_true(@auth.permit(ReadWrite, @client.CMD_GROUP_COMMIT))
  assert_true(!@auth.permit(ReadOnly, @client.CMD_GROUP_COMMIT))
  assert_true(!@auth.permit(Node, @client.CMD_GROUP_COMMIT))
}

///|
test "token comparison does not leak where a difference is" {
  assert_true(@auth.constant_time_eq("s3cret", "s3cret"))
  assert_true(!@auth.constant_time_eq("s3cret", "s3creu"))
  // a shared prefix is not "closer" than a different first byte: both
  // are simply unequal
  assert_true(!@auth.constant_time_eq("s3cret", "s3cre"))
  assert_true(!@auth.constant_time_eq("s3cre", "s3cret"))
  assert_true(!@auth.constant_time_eq("", "s3cret"))
  assert_true(@auth.constant_time_eq("", ""))
  // roles parse from their wire names and nothing else
  assert_eq(@auth.parse_role("read-write"), Ok(ReadWrite))
  assert_true(@auth.parse_role("admin") is Err(_))
  assert_eq(@auth.role_name(Node), "node")
}

///|
test "authorize_topic: no grants means the role alone governs" {
  let identity = @auth.Identity::{
    name: "app",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(@auth.authorize_topic(identity, "events", write=true) is Ok(_))
  assert_true(@auth.authorize_topic(identity, "events", write=false) is Ok(_))
  let reader = @auth.Identity::{
    name: "ro",
    role: ReadOnly,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  // the ROLE table still governs kind: this second gate narrows, it
  // does not widen (the runner checks permit first)
  assert_true(@auth.authorize_topic(reader, "events", write=true) is Ok(_))
}

///|
test "authorize_topic: grants narrow to their topics" {
  let granted = [
    @auth.TopicGrant::{ topic: "orders", read: true, write: true, },
    @auth.TopicGrant::{ topic: "audit", read: true, write: false, },
  ]
  let identity = @auth.Identity::{
    name: "svc",
    role: ReadWrite,
    grants: granted,
    max_rps: 0,
    max_connections: 0,
    tenant: "",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  // granted topics: read and write as granted
  assert_true(@auth.authorize_topic(identity, "orders", write=true) is Ok(_))
  assert_true(@auth.authorize_topic(identity, "orders", write=false) is Ok(_))
  assert_true(@auth.authorize_topic(identity, "audit", write=false) is Ok(_))
  // audit is read-granted only: the write refusal names user, verb, topic
  match @auth.authorize_topic(identity, "audit", write=true) {
    Err(message) => {
      assert_true(message.contains("svc"))
      assert_true(message.contains("may not write"))
      assert_true(message.contains("audit"))
    }
    Ok(_) => abort("a read-only grant permitted a write")
  }
  // a topic the grants do not cover: the refusal says so
  match @auth.authorize_topic(identity, "other", write=true) {
    Err(message) => assert_true(message.contains("cover other topics"))
    Ok(_) => abort("an ungranted topic was allowed")
  }
}

///|
test "authorize_topic: nodes and root are infrastructure, not tenants" {
  let node = @auth.Identity::{
    name: "spu-a",
    role: Node,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(@auth.authorize_topic(node, "anything", write=true) is Ok(_))
  // a tenant-bound Node does not inherit that infrastructure bypass
  let scoped_node = @auth.Identity::{
    name: "nodeacme",
    role: Node,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(
    @auth.authorize_topic(scoped_node, "acme-orders", write=true) is Ok(_),
  )
  assert_true(
    @auth.authorize_topic(scoped_node, "beta-orders", write=false) is Err(_),
  )
  let root = @auth.Identity::{
    name: "root",
    role: Root,
    grants: [@auth.TopicGrant::{ topic: "narrow", read: true, write: false, }],
    max_rps: 0,
    max_connections: 0,
    tenant: "",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  // even a Root whose grants would narrow it stays Root: grants narrow
  // tenants, and the operator is not one
  assert_true(@auth.authorize_topic(root, "anything", write=true) is Ok(_))
}

///|
test "high priority survives authentication" {
  let credential = @auth.Credential::{
    name: "hi",
    token: "high-priority-token",
    role: Root,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: true,
  }
  match @auth.authenticate([credential], "high-priority-token") {
    Some(identity) => assert_true(identity.high_priority)
    None => abort("the high-priority credential did not authenticate")
  }
}

///|
test "a tenant topic prefix is a data-plane boundary, and grants still narrow" {
  let identity = @auth.Identity::{
    name: "alice",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(@auth.tenant_allows_topic(identity, "acme-orders"))
  assert_true(!@auth.tenant_allows_topic(identity, "beta-orders"))
  assert_true(
    @auth.authorize_topic(identity, "acme-orders", write=true) is Ok(_),
  )
  match @auth.authorize_topic(identity, "beta-orders", write=false) {
    Err(e) => assert_true(e.contains("outside tenant"))
    Ok(_) => abort("a tenant credential crossed its topic prefix")
  }
  let granted = @auth.Identity::{
    name: "bob",
    role: ReadWrite,
    grants: [
      @auth.TopicGrant::{ topic: "acme-orders", read: true, write: false, },
    ],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(
    @auth.authorize_topic(granted, "acme-orders", write=false) is Ok(_),
  )
  assert_true(
    @auth.authorize_topic(granted, "acme-orders", write=true) is Err(_),
  )
  assert_true(
    @auth.authorize_topic(granted, "acme-other", write=false) is Err(_),
  )
  // no prefix: the tenant stays a quota-only grouping (old behaviour)
  let quota_only = @auth.Identity::{
    name: "carol",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(
    @auth.authorize_topic(quota_only, "anything", write=true) is Ok(_),
  )
  // A root credential BOUND to a tenant is still inside that tenant; only
  // an unbound Node and a root without a tenant are global; a tenant-bound
  // Node no longer inherits the infrastructure bypass.
  let root = @auth.Identity::{
    name: "root",
    role: Root,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(@auth.authorize_topic(root, "acme-orders", write=true) is Ok(_))
  match @auth.authorize_topic(root, "beta-orders", write=true) {
    Err(e) => assert_true(e.contains("outside tenant"))
    Ok(_) => abort("a tenant-bound root credential crossed its topic prefix")
  }
  let node = @auth.Identity::{
    name: "spu",
    role: Node,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(@auth.authorize_topic(node, "acme-orders", write=true) is Ok(_))
  match @auth.authorize_topic(node, "beta-orders", write=true) {
    Err(e) => assert_true(e.contains("outside tenant"))
    Ok(_) => abort("a tenant-bound Node credential crossed its topic prefix")
  }
}

///|
test "authentication carries the tenant topic prefix" {
  let credential = @auth.Credential::{
    name: "alice",
    token: "tenant-prefix-token",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  match @auth.authenticate([credential], "tenant-prefix-token") {
    Some(identity) => assert_eq(identity.tenant_prefix, "acme-")
    None => abort("the tenant credential did not authenticate")
  }
}

///|
test "node drain is an operator-only command" {
  assert_true(@auth.permit(Root, @client.CMD_NODE_DRAIN))
  assert_true(!@auth.permit(ReadWrite, @client.CMD_NODE_DRAIN))
  assert_true(!@auth.permit(ReadOnly, @client.CMD_NODE_DRAIN))
  assert_true(!@auth.permit(Node, @client.CMD_NODE_DRAIN))
}

///|
test "a tenant group prefix bounds consumer group names" {
  let credential = @auth.Credential::{
    name: "alice",
    token: "group-prefix-token",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "acme-g-",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  let identity = match @auth.authenticate([credential], "group-prefix-token") {
    Some(identity) => identity
    None => abort("the group-prefix credential did not authenticate")
  }
  assert_true(@auth.tenant_allows_group(identity, "acme-g-one"))
  assert_true(!@auth.tenant_allows_group(identity, "beta-g-one"))
  let legacy = @auth.Identity::{
    name: "carol",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "legacy",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(@auth.tenant_allows_group(legacy, "anything"))
}

///|
test "a tenant run prefix bounds run and task names" {
  let credential = @auth.Credential::{
    name: "alice",
    token: "run-prefix-token",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "acme-r-",
    member_prefix: "",
    high_priority: false,
  }
  let identity = match @auth.authenticate([credential], "run-prefix-token") {
    Some(identity) => identity
    None => abort("the run-prefix credential did not authenticate")
  }
  assert_true(@auth.tenant_allows_run(identity, "acme-r-1"))
  assert_true(!@auth.tenant_allows_run(identity, "beta-r-1"))
  let legacy = @auth.Identity::{
    name: "carol",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "legacy",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(@auth.tenant_allows_run(legacy, "anything"))
}

///|
test "a tenant-bound Node cannot issue cluster node infrastructure commands" {
  let scoped = @auth.Identity::{
    name: "nodeacme",
    role: Node,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "",
    run_prefix: "acme-",
    member_prefix: "",
    high_priority: false,
  }
  for
    cmd in [
      @client.CMD_REGISTER,
      @client.CMD_HEARTBEAT,
      @client.CMD_LEADER,
      @client.CMD_SYNC_FETCH,
      @client.CMD_SYNC_ACK,
      @client.CMD_SYNC_DIGEST,
      @client.CMD_SYNC_SURVIVOR,
      @client.CMD_PRODUCER_EPOCH,
      @client.CMD_CONFIRM,
    ] {
    assert_true(@auth.is_cluster_node_infrastructure_command(cmd))
    assert_true(!@auth.tenant_bound_may_issue_node_infrastructure(scoped, cmd))
  }
  // worker/report commands are outside the infrastructure boundary
  assert_true(
    @auth.tenant_bound_may_issue_node_infrastructure(
      scoped,
      @client.CMD_WORKER_HEARTBEAT,
    ),
  )
  assert_true(
    @auth.tenant_bound_may_issue_node_infrastructure(
      scoped,
      @client.CMD_RUN_REPORT,
    ),
  )
  assert_true(
    !@auth.is_cluster_node_infrastructure_command(@client.CMD_WORKER_HEARTBEAT),
  )
  // an unbound Node credential remains the cluster infrastructure identity
  let global = @auth.Identity::{
    name: "nodeglobal",
    role: Node,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  for
    cmd in [
      @client.CMD_REGISTER,
      @client.CMD_HEARTBEAT,
      @client.CMD_LEADER,
      @client.CMD_SYNC_FETCH,
      @client.CMD_SYNC_ACK,
      @client.CMD_SYNC_DIGEST,
      @client.CMD_SYNC_SURVIVOR,
      @client.CMD_PRODUCER_EPOCH,
      @client.CMD_CONFIRM,
    ] {
    assert_true(@auth.tenant_bound_may_issue_node_infrastructure(global, cmd))
  }
}

///|
test "a tenant-bound Root cannot forge node infrastructure, but may still ask for leaders" {
  let root = @auth.Identity::{
    name: "rootacme",
    role: Root,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "",
    run_prefix: "acme-",
    member_prefix: "",
    high_priority: false,
  }
  for
    cmd in [
      @client.CMD_REGISTER,
      @client.CMD_HEARTBEAT,
      @client.CMD_SYNC_FETCH,
      @client.CMD_SYNC_ACK,
      @client.CMD_SYNC_DIGEST,
      @client.CMD_SYNC_SURVIVOR,
      @client.CMD_PRODUCER_EPOCH,
      @client.CMD_CONFIRM,
    ] {
    assert_true(!@auth.tenant_bound_may_issue_node_infrastructure(root, cmd))
  }
  // the read-only leader lookup is still available to a tenant-bound operator
  assert_true(
    @auth.tenant_bound_may_issue_node_infrastructure(root, @client.CMD_LEADER),
  )
  assert_true(
    @auth.tenant_bound_may_issue_node_infrastructure(
      root,
      @client.CMD_RUN_REPORT,
    ),
  )
  let writer = @auth.Identity::{
    name: "alice",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "",
    run_prefix: "acme-",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(
    @auth.tenant_bound_may_issue_node_infrastructure(writer, @client.CMD_LEADER),
  )
}

///|
test "member_prefix scopes which group member ids a tenant may act as" {
  let scoped = @auth.Identity::{
    name: "alice",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "acme",
    tenant_prefix: "acme-",
    group_prefix: "g-",
    run_prefix: "",
    member_prefix: "acme-m-",
    high_priority: false,
  }
  assert_true(@auth.tenant_allows_member(scoped, "acme-m-1"))
  assert_true(!@auth.tenant_allows_member(scoped, "beta-m-1"))
  assert_true(!@auth.tenant_allows_member(scoped, "m1"))
  let unscoped = @auth.Identity::{
    name: "carol",
    role: ReadWrite,
    grants: [],
    max_rps: 0,
    max_connections: 0,
    tenant: "legacy",
    tenant_prefix: "",
    group_prefix: "",
    run_prefix: "",
    member_prefix: "",
    high_priority: false,
  }
  assert_true(@auth.tenant_allows_member(unscoped, "anything"))
}
