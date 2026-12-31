// SPDX-License-Identifier: Apache-2.0
// Authentication at the node (P12): the credential table, and the gate
// every connection passes through before it is served.
//
// Two decisions worth stating:
//
//   * **off by default, and loud about it.** A node with no `auth.json`
//     behaves exactly as it did before this milestone — every existing
//     deployment and gate keeps working — and says so in its startup
//     log. Security that turns itself on would break someone's
//     automation; security that turns itself on *silently* would be
//     worse.
//   * **the gate answers, the dispatcher decides.** Identifying a
//     connection is one thing; whether that identity may run a command
//     is another, and it lives in `core/auth`'s table, not here.

///|
/// The credential table as it is stored: `{ "credentials": [ { "name",
/// "token", "role" } ] }`.
struct AuthConfig {
  credentials : Array[@auth.Credential]
  /// (tenant, run_prefix, max_tasks) for every tenant that declared a
  /// run_prefix, in declaration order. The scheduler attributes a task by
  /// the longest matching run_prefix and enforces max_tasks (0 = unlimited).
  tenant_task_caps : Array[(String, String, Int32)]
  /// (tenant, topic_prefix, max_topics) for every tenant that declared a
  /// max_topics quota on its topic_prefix.
  tenant_topic_caps : Array[(String, String, Int32)]
  /// (tenant, topic_prefix, max_partitions) for every tenant that declared a
  /// total-partition quota across its topic_prefix.
  tenant_partition_caps : Array[(String, String, Int32)]
}

///|
/// One tenant's parsed policy: quotas plus the optional namespace prefixes.
/// A single struct keeps the five fields from turning into index-addressed
/// tuples as more names become tenant-scoped.
priv struct TenantPolicy {
  max_rps : Int32
  max_connections : Int32
  topic_prefix : String
  group_prefix : String
  run_prefix : String
  member_prefix : String
  max_topics : Int32
  max_partitions : Int32
}

///|
fn auth_path(data_dir : String) -> String {
  "\{data_dir}/auth.json"
}

///|
/// Reads the credential table. All parse failures come back as Err —
/// STARTUP turns them into fail-fast (a broken auth.json must not be
/// silently ignored), while a RELOAD (P24) keeps the previous table
/// serving and warns. One parser, two policies at the call sites.
fn AuthConfig::load_result(data_dir : String) -> Result[AuthConfig, String] {
  let path = auth_path(data_dir)
  match @fs.exists(path) {
    Ok(true) => ()
    _ =>
      return Ok(AuthConfig::{
        credentials: [],
        tenant_task_caps: [],
        tenant_topic_caps: [],
        tenant_partition_caps: [],
      })
  }
  let bytes = match @fs.read_file(path) {
    Ok(bytes) => bytes
    Err(e) => return Err("read \{path}: \{e}")
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  let json = @json.parse(text[0:text.length()]) catch {
    e => return Err("corrupt \{path}: \{e}")
  }
  let entries = match json.value("credentials") {
    Some(Array(entries)) => entries
    _ => return Err("corrupt \{path}: missing credentials array")
  }
  let credentials : Array[@auth.Credential] = []
  // optional top-level tenant quotas: {name: {max_rps?, max_connections?}}
  // A credential with `tenant` uses these shared values; credentials in the
  // same tenant share one rate-limit/connection bucket in the hub.
  let tenants : Map[String, TenantPolicy] = {}
  let tenant_task_caps : Array[(String, String, Int32)] = []
  let tenant_topic_caps : Array[(String, String, Int32)] = []
  let tenant_partition_caps : Array[(String, String, Int32)] = []
  match json.value("tenants") {
    None => ()
    Some(Object(obj)) =>
      for tenant_name, tenant_value in obj {
        let tenant_obj = match tenant_value {
          Object(o) => o
          _ =>
            return Err(
              "corrupt \{path}: tenant \{tenant_name} must be an object",
            )
        }
        let mut tenant_rps = 0
        let mut tenant_connections = 0
        let mut tenant_prefix = ""
        let mut tenant_group_prefix = ""
        let mut tenant_run_prefix = ""
        let mut tenant_member_prefix = ""
        let mut tenant_max_tasks = 0
        let mut tenant_max_topics = 0
        let mut tenant_max_partitions = 0
        for field, value in tenant_obj {
          if field == "topic_prefix" {
            let prefix = match value {
              String(text) => text
              _ =>
                return Err(
                  "\{path}: tenant \{tenant_name} topic_prefix must be a string",
                )
            }
            if !valid_topic(prefix) {
              return Err(
                "\{path}: tenant \{tenant_name} topic_prefix must be a non-empty valid topic-name prefix",
              )
            }
            tenant_prefix = prefix
            continue
          }
          if field == "group_prefix" {
            let prefix = match value {
              String(text) => text
              _ =>
                return Err(
                  "\{path}: tenant \{tenant_name} group_prefix must be a string",
                )
            }
            if prefix.length() == 0 {
              return Err(
                "\{path}: tenant \{tenant_name} group_prefix must not be empty",
              )
            }
            tenant_group_prefix = prefix
            continue
          }
          if field == "run_prefix" {
            let prefix = match value {
              String(text) => text
              _ =>
                return Err(
                  "\{path}: tenant \{tenant_name} run_prefix must be a string",
                )
            }
            if prefix.length() == 0 {
              return Err(
                "\{path}: tenant \{tenant_name} run_prefix must not be empty",
              )
            }
            tenant_run_prefix = prefix
            continue
          }
          if field == "member_prefix" {
            let prefix = match value {
              String(text) => text
              _ =>
                return Err(
                  "\{path}: tenant \{tenant_name} member_prefix must be a string",
                )
            }
            if prefix.length() == 0 {
              return Err(
                "\{path}: tenant \{tenant_name} member_prefix must not be empty",
              )
            }
            tenant_member_prefix = prefix
            continue
          }
          if field != "max_rps" &&
            field != "max_connections" &&
            field != "max_tasks" &&
            field != "max_topics" &&
            field != "max_partitions" {
            return Err(
              "\{path}: tenant \{tenant_name}: unknown field \"\{field}\" (max_rps, max_connections, max_tasks, max_topics, max_partitions, topic_prefix, group_prefix, run_prefix, member_prefix)",
            )
          }
          let quota = match value {
            Number(n, ..) => {
              let integer = n.to_int()
              if integer.to_double() != n || integer < 0 {
                return Err(
                  "\{path}: tenant \{tenant_name} \{field} must be a non-negative integer",
                )
              }
              integer
            }
            _ =>
              return Err(
                "\{path}: tenant \{tenant_name} \{field} must be a number",
              )
          }
          if field == "max_rps" {
            tenant_rps = quota
          } else if field == "max_connections" {
            tenant_connections = quota
          } else if field == "max_tasks" {
            tenant_max_tasks = quota
          } else if field == "max_topics" {
            tenant_max_topics = quota
          } else {
            tenant_max_partitions = quota
          }
        }
        if tenant_max_tasks > 0 && tenant_run_prefix.length() == 0 {
          return Err(
            "\{path}: tenant \{tenant_name} max_tasks requires a non-empty run_prefix (task names are matched by it)",
          )
        }
        if tenant_max_topics > 0 && tenant_prefix.length() == 0 {
          return Err(
            "\{path}: tenant \{tenant_name} max_topics requires a non-empty topic_prefix (topics are matched by it)",
          )
        }
        if tenant_max_partitions > 0 && tenant_prefix.length() == 0 {
          return Err(
            "\{path}: tenant \{tenant_name} max_partitions requires a non-empty topic_prefix (topics are matched by it)",
          )
        }
        if tenant_max_partitions > 0 {
          tenant_partition_caps.push(
            (tenant_name, tenant_prefix, tenant_max_partitions),
          )
        }
        if tenant_max_topics > 0 {
          tenant_topic_caps.push(
            (tenant_name, tenant_prefix, tenant_max_topics),
          )
        }
        if tenant_run_prefix.length() > 0 {
          tenant_task_caps.push(
            (tenant_name, tenant_run_prefix, tenant_max_tasks),
          )
        }
        tenants[tenant_name] = TenantPolicy::{
          max_rps: tenant_rps,
          max_connections: tenant_connections,
          topic_prefix: tenant_prefix,
          group_prefix: tenant_group_prefix,
          run_prefix: tenant_run_prefix,
          member_prefix: tenant_member_prefix,
          max_topics: tenant_max_topics,
          max_partitions: tenant_max_partitions,
        }
      }
    Some(_) => return Err("corrupt \{path}: tenants must be an object")
  }
  for entry in entries {
    let name = match entry.value("name") {
      Some(String(name)) => name
      _ => return Err("corrupt \{path}: a credential has no name")
    }
    let token = match entry.value("token") {
      Some(String(token)) => token
      _ => return Err("corrupt \{path}: credential \{name} has no token")
    }
    if token.length() < 8 {
      return Err(
        "\{path}: credential \{name} has a token shorter than 8 characters; short secrets are not secrets",
      )
    }
    let role = match entry.value("role") {
      Some(String(role)) =>
        match @auth.parse_role(role) {
          Ok(role) => role
          Err(e) => return Err("\{path}: credential \{name}: \{e}")
        }
      _ => return Err("corrupt \{path}: credential \{name} has no role")
    }
    // per-topic grants (P21): optional per credential. Presence narrows
    // the credential to the granted topics. Typos fail at load — a
    // misspelled "write" must not silently grant nothing.
    let grants : Array[@auth.TopicGrant] = match entry.value("grants") {
      Some(Array(grant_entries)) => {
        let parsed : Array[@auth.TopicGrant] = []
        for grant in grant_entries {
          let obj = match grant {
            Object(obj) => obj
            _ => return Err("corrupt \{path}: a grant must be an object")
          }
          for key, _ in obj {
            let known = key == "topic" || key == "read" || key == "write"
            if !known {
              return Err(
                "\{path}: unknown grant field \"\{key}\" (topic, read, write)",
              )
            }
          }
          let topic = match obj.get("topic") {
            Some(String(topic)) => topic
            _ => return Err("corrupt \{path}: a grant has no topic")
          }
          if !valid_topic(topic) {
            return Err(
              "\{path}: grant topic \{topic} is not a valid topic name",
            )
          }
          for earlier in parsed {
            if earlier.topic == topic {
              return Err("\{path}: duplicate grant for topic \{topic}")
            }
          }
          let read = match obj.get("read") {
            Some(True) => true
            Some(False) => false
            _ =>
              return Err("corrupt \{path}: grant \{topic} needs a boolean read")
          }
          let write = match obj.get("write") {
            Some(True) => true
            Some(False) => false
            _ =>
              return Err(
                "corrupt \{path}: grant \{topic} needs a boolean write",
              )
          }
          if !read && !write {
            return Err(
              "\{path}: grant \{topic} grants neither read nor write — delete it instead",
            )
          }
          parsed.push(@auth.TopicGrant::{ topic, read, write, })
        }
        parsed
      }
      Some(_) => return Err("corrupt \{path}: grants must be an array")
      None => []
    }
    let tenant = match entry.value("tenant") {
      None => ""
      Some(String(text)) => text
      Some(_) =>
        return Err(
          "corrupt \{path}: credential \{name} tenant must be a string",
        )
    }
    let high_priority = match entry.value("priority") {
      None => false
      Some(String("high")) => true
      Some(String("normal")) => false
      Some(String(_)) =>
        return Err(
          "\{path}: credential \{name} priority must be \"high\" or \"normal\"",
        )
      Some(_) =>
        return Err(
          "\{path}: credential \{name} priority must be a string (\"high\" or \"normal\")",
        )
    }
    if tenant.length() > 0 && !tenants.contains(tenant) {
      return Err(
        "\{path}: credential \{name} references unknown tenant \{tenant}",
      )
    }
    if tenant.length() > 0 &&
      (
        entry.value("max_rps") is Some(_) ||
        entry.value("max_connections") is Some(_)
      ) {
      return Err(
        "\{path}: credential \{name} may set tenant or max_rps/max_connections, not both",
      )
    }
    let mut max_rps = 0
    let mut max_connections = 0
    let mut tenant_prefix = ""
    let mut group_prefix = ""
    let mut run_prefix = ""
    let mut member_prefix = ""
    if tenant.length() > 0 {
      match tenants.get(tenant) {
        Some(policy) => {
          max_rps = policy.max_rps
          max_connections = policy.max_connections
          tenant_prefix = policy.topic_prefix
          group_prefix = policy.group_prefix
          run_prefix = policy.run_prefix
          member_prefix = policy.member_prefix
        }
        None => ()
      }
    } else {
      max_rps = match entry.value("max_rps") {
        None => 0
        Some(Number(n, ..)) => {
          let value = n.to_int()
          if value.to_double() != n || value < 0 {
            return Err(
              "corrupt \{path}: credential \{name} max_rps must be a non-negative integer",
            )
          }
          value
        }
        Some(_) =>
          return Err(
            "corrupt \{path}: credential \{name} max_rps must be a number",
          )
      }
      max_connections = match entry.value("max_connections") {
        None => 0
        Some(Number(n, ..)) => {
          let value = n.to_int()
          if value.to_double() != n || value < 0 {
            return Err(
              "corrupt \{path}: credential \{name} max_connections must be a non-negative integer",
            )
          }
          value
        }
        Some(_) =>
          return Err(
            "corrupt \{path}: credential \{name} max_connections must be a number",
          )
      }
    }
    credentials.push(@auth.Credential::{
      name,
      token,
      role,
      grants,
      max_rps,
      max_connections,
      tenant,
      tenant_prefix,
      group_prefix,
      run_prefix,
      member_prefix,
      high_priority,
    })
  }
  Ok(AuthConfig::{
    credentials,
    tenant_task_caps,
    tenant_topic_caps,
    tenant_partition_caps,
  })
}

///|
/// The tenant total-partition quota for this (tenant, topic_prefix), or 0 when
/// none was declared.
fn tenant_partition_cap(
  data_dir : String,
  tenant : String,
  topic_prefix : String,
) -> Int32 {
  match AuthConfig::load_result(data_dir) {
    Ok(config) => {
      let mut cap = 0
      for entry in config.tenant_partition_caps {
        if entry.0 == tenant && entry.1 == topic_prefix {
          cap = entry.2
        }
      }
      cap
    }
    Err(_) => 0
  }
}

///|
/// The tenant topic-count quota for this (tenant, topic_prefix), or 0 when
/// the tenant declared none. Called at topic-create time with the identity's
/// own tenant and prefix; the count is over declared topics matching prefix.
fn tenant_topic_cap(
  data_dir : String,
  tenant : String,
  topic_prefix : String,
) -> Int32 {
  match AuthConfig::load_result(data_dir) {
    Ok(config) => {
      let mut cap = 0
      for entry in config.tenant_topic_caps {
        if entry.0 == tenant && entry.1 == topic_prefix {
          cap = entry.2
        }
      }
      cap
    }
    Err(_) => 0
  }
}

///|
/// The tenant task-cap table for a data dir, read from auth.json at call time.
/// A missing file means no quotas; an unreadable/corrupt one is treated as no
/// caps here (auth itself reports it at startup/reload) so a scheduler tick
/// never dies on it.
fn tenant_task_caps(data_dir : String) -> Array[(String, String, Int32)] {
  match AuthConfig::load_result(data_dir) {
    Ok(config) => config.tenant_task_caps
    Err(_) => []
  }
}

///|
/// The startup read: a broken auth.json is a refusal to boot, not a
/// silent trust-everything (the whole point of the credentials file).
fn AuthConfig::load(data_dir : String) -> AuthConfig {
  match AuthConfig::load_result(data_dir) {
    Ok(config) => config
    Err(e) => fail(e)
  }
}

///|
/// Whether this node requires credentials at all.
fn AuthConfig::required(self : AuthConfig) -> Bool {
  self.credentials.length() > 0
}

///|
/// Identifies a presented token, or None.
fn AuthConfig::identify(self : AuthConfig, token : String) -> @auth.Identity? {
  @auth.authenticate(self.credentials, token)
}

///|
/// Announces the mode at startup. A node running without authentication
/// must say so — an operator should never have to guess which mode
/// their cluster is in.
fn announce_auth_mode(
  data_dir : String,
  config : AuthConfig,
  tls_enabled : Bool,
) -> Unit {
  if config.required() {
    let with_grants = config.credentials
      .filter(credential => credential.grants.length() > 0)
      .length()
    note(
      "authentication ENABLED (\{config.credentials.length()} credential(s), \{with_grants} with per-topic grants, from \{auth_path(data_dir)})",
    )
    // the loud-cleartext warning (P24): a credential check that travels
    // unprotected is a decision an operator must never make by accident
    if !tls_enabled {
      note(
        "warning: authentication is ENABLED but this listener is PLAINTEXT — credentials travel in cleartext on this port; add --tls-cert/--tls-key or remove auth.json for a trusted local dev dir",
      )
    }
  } else {
    note(
      "authentication DISABLED (no credentials in \{auth_path(data_dir)}): every connection is trusted — intended for local development",
    )
  }
}

///|
/// The per-connection gate: what the transport handshake needs to know
/// about this node's authentication, plus the identity it resolved.
struct AuthGate {
  /// mutable so the rotation watcher (P24) can install a reloaded
  /// credential table: connections that already authenticated keep
  /// their identity; new handshakes answer to the new table
  mut config : AuthConfig
  /// where this node's audit lines go (P21): the handshake is where
  /// authentication outcomes are decided, so it is where they are
  /// recorded
  data_dir : String
}

///|
/// The answer to an AUTH attempt, as the transport needs it.
enum AuthOutcome {
  /// The credential was accepted; the identity rides with the session.
  Accepted(@auth.Identity)
  /// No credential configured on this node: everything is trusted (and
  /// the identity is a local one, so permission checks still run).
  NotRequired
  /// Required and missing or wrong.
  Rejected(String)
}

///|
/// Validates a presented token. Called by the transport layer's
/// handshake, which is the only place that knows whether a connection
/// has authenticated yet.
fn AuthGate::present(self : AuthGate, token : String) -> AuthOutcome {
  if !self.config.required() {
    return NotRequired
  }
  match self.config.identify(token) {
    Some(identity) => {
      // the outcome of every authentication attempt is an audit event
      // (allow AND deny: the timeline needs both) — the token itself
      // never is, which P12's gate greps for
      audit_auth(
        self.data_dir,
        Some(identity.name),
        "allow",
        "credential accepted",
      )
      Accepted(identity)
    }
    None => {
      audit_auth(self.data_dir, None, "deny", "unknown credential")
      Rejected("unknown credential")
    }
  }
}

// ---------------------------------------------------------------------
// TLS (P12): the flags, and the transports they choose. Kept here, next
// to the credential plumbing, because both answer the same operator
// question — "how does this process talk to a peer" — and an operator
// sets them together.

///|
/// What a client needs to speak TLS: the trust anchor, and optionally a
/// client certificate (a node that must present one).
pub(all) struct TlsOptions {
  ca : String
  cert : String?
  key : String?
}

///|
/// Reads the TLS configuration, or None when this process speaks
/// plaintext. A client cannot "default to TLS": there is no trust anchor
/// to default to, and silently trusting everything would be worse than
/// being clear.
///
/// A flag wins and the environment fills the gap, which is the precedent
/// `--token`/`MOONFLUX_TOKEN` already set. It matters for callers with no
/// flag parser at all — a group member's coordinator calls, a node's
/// background pulls — where the alternative is threading a transport
/// parameter through a dozen functions that have no opinion about it.
fn tls_options(flags : Flags) -> TlsOptions? {
  tls_options_from(
    flag_or_env(flags, "tls-ca", "MOONFLUX_TLS_CA"),
    flag_or_env(flags, "tls-cert", "MOONFLUX_TLS_CERT"),
    flag_or_env(flags, "tls-key", "MOONFLUX_TLS_KEY"),
  )
}

///|
/// A flag if it was given, the environment otherwise.
fn flag_or_env(flags : Flags, flag : String, variable : String) -> String? {
  match flags.get(flag) {
    Some(value) => Some(value)
    None => @env.get_env_var(variable)
  }
}

///|
/// The environment's TLS configuration (same variables, no flags).
fn env_tls_options() -> TlsOptions? {
  tls_options_from(
    @env.get_env_var("MOONFLUX_TLS_CA"),
    @env.get_env_var("MOONFLUX_TLS_CERT"),
    @env.get_env_var("MOONFLUX_TLS_KEY"),
  )
}

///|
/// One place decides what a trust anchor plus an optional client
/// certificate mean, so every reader above agrees.
fn tls_options_from(ca : String?, cert : String?, key : String?) -> TlsOptions? {
  match ca {
    None => None
    Some(ca) => Some(TlsOptions::{ ca, cert, key, })
  }
}

///|
/// How long a client waits for a TLS handshake before giving up.
const CLIENT_HANDSHAKE_TIMEOUT_MS : Int32 = 5000

///|
/// A consumer over either transport. One place decides, so `consume`
/// (plain, committed, partitioned, or a group member) cannot end up on a
/// different transport than its flags asked for.
fn connect_consumer_transport(
  host : String,
  port : Int32,
  token : String?,
  tls : TlsOptions?,
) -> Result[@client.Consumer, @client.ClientError] {
  match tls {
    None => @native.connect_consumer_with(host, port, token)
    Some(options) => {
      let conn = match
        @native.tcp_tls(
          host,
          port,
          options.ca,
          options.cert,
          options.key,
          CLIENT_HANDSHAKE_TIMEOUT_MS,
        ) {
        Ok(conn) => conn
        Err(e) => return Err(@client.Transport(e))
      }
      @client.Consumer::from_conn_with(conn, token)
    }
  }
}

///|
/// A consumer with a read deadline on every request. Used by the cluster
/// topic feed so a paused/dead leader fails the fetch instead of hanging the
/// run; the caller retries and re-resolves the leader on its next round.
fn connect_consumer_transport_timeout(
  host : String,
  port : Int32,
  token : String?,
  tls : TlsOptions?,
  timeout_ms : Int32,
) -> Result[@client.Consumer, @client.ClientError] {
  match tls {
    None => {
      let conn = match @native.tcp_with_timeout(host, port, timeout_ms) {
        Ok(conn) => conn
        Err(e) => return Err(@client.Transport(e))
      }
      @client.Consumer::from_conn_with(conn, token)
    }
    Some(options) => {
      let conn = match
        @native.tls_conn_with_timeout(
          host,
          port,
          options.ca,
          options.cert,
          options.key,
          CLIENT_HANDSHAKE_TIMEOUT_MS,
          timeout_ms,
        ) {
        Ok(conn) => conn
        Err(e) => return Err(@client.Transport(e))
      }
      @client.Consumer::from_conn_with(conn, token)
    }
  }
}

///|
/// A producer over either transport.
fn connect_producer_transport(
  host : String,
  port : Int32,
  token : String?,
  tls : TlsOptions?,
) -> Result[@client.Producer, @client.ClientError] {
  match tls {
    None => @native.connect_producer_with(host, port, token)
    Some(options) => {
      let conn = match
        @native.tcp_tls(
          host,
          port,
          options.ca,
          options.cert,
          options.key,
          CLIENT_HANDSHAKE_TIMEOUT_MS,
        ) {
        Ok(conn) => conn
        Err(e) => return Err(@client.Transport(e))
      }
      @client.Producer::from_conn_with(conn, token)
    }
  }
}

// ---------------------------------------------------------------------
// Node-to-node (P12/T59). A node both serves and dials, so it has two
// sides to configure, and they must be configured *together*: a node
// that authenticates outbound but serves unauthenticated is a security
// face with a hole in it, and one that serves TLS but dials plaintext
// cannot reach its own peers.

///|
/// How this node talks to a peer: the credential it presents and the
/// transport it presents it over. One value threaded through every
/// outbound call (control plane, leader, peer), so "which of my calls
/// authenticate?" has one answer instead of a per-call-site answer.
pub(all) struct PeerLink {
  token : String?
  tls : TlsOptions?
}

///|
/// The link this process presents when it dials (`--token`, `--tls-ca`,
/// and optionally `--tls-cert`/`--tls-key` when peers require mutual
/// TLS). The same flags a client reads, because it is the same question:
/// a node is a client of its peers.
fn peer_link(flags : Flags) -> PeerLink {
  PeerLink::{ token: client_token(flags), tls: tls_options(flags), }
}

///|
/// How long a node's control/peer call may spend in the TLS handshake.
/// Shorter than the client's patience: a node has a tick to keep, and a
/// peer that cannot finish a handshake in this long is not going to.
const NODE_HANDSHAKE_TIMEOUT_MS : Int32 = 1000

///|
/// The listener side: `--tls-cert`/`--tls-key` turn TLS on for this
/// process's port, `--tls-ca` (with `--tls-require-client`) makes peers
/// present a certificate too. Returns None for plaintext — a listener
/// cannot "default to TLS" either, and an operator who forgot the flags
/// should get a loud plaintext server rather than a silent one.
fn tls_listener(flags : Flags) -> @tls.TlsContext? {
  let cert = match flags.get("tls-cert") {
    None => return None
    Some(cert) => cert
  }
  let key = flags.require("tls-key")
  let ca = flags.get("tls-ca") |> unwrap_or("")
  let require_client = flags.get("tls-require-client") is Some(_)
  match @tls.server_context(cert, key, ca, require_client) {
    Ok(context) => {
      note(
        "TLS ENABLED on this listener (certificate \{cert}\{if require_client {", peers must present a certificate" } else {""}})",
      )
      Some(context)
    }
    Err(e) => fail(e)
  }
}
