// SPDX-License-Identifier: Apache-2.0
// `moonflux mcp ...`: AI interaction surface entry points.
//   mcp serve --stdio | --listen host:port [--data-dir D] [--allow-write]
//             [--allow-read-data] [--audit-reads] [--allow-origin LIST]
//             [--max-connections N] [--max-rps N] [--max-rps-reserve N]
//   mcp config --client claude|cursor|codex [--url URL] ...

///|
extern "C" fn mcp_stdout_to_stderr() -> Unit = "mf_mcp_stdout_to_stderr"

///|
extern "C" fn mcp_stdout_restore() -> Unit = "mf_mcp_stdout_restore"

///|
fn cmd_mcp(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("mcp: missing verb (serve, config)")
  }
  let verb = argv[0]
  let rest = if argv.length() > 1 {
    argv[1:argv.length()].to_owned()
  } else {
    []
  }
  match verb {
    "serve" => mcp_serve(rest)
    "config" => mcp_config(rest)
    _ => fail("mcp: unknown verb '\{verb}' (known: serve, config)")
  }
}

///|
fn mcp_parse_origins(flags : Flags) -> Array[String] {
  let out : Array[String] = []
  match flags.get("allow-origin") {
    Some(text) =>
      for part in text.split(",") {
        let origin = part.trim().to_owned()
        if origin.length() > 0 {
          if !origin.has_prefix("http://") && !origin.has_prefix("https://") {
            fail(
              "--allow-origin expects http://host[:port] origins (got '\{origin}')",
            )
          }
          out.push(origin)
        }
      }
    None => ()
  }
  out
}

///|
fn mcp_config_from_flags(
  flags : Flags,
  http : Bool,
  host : String,
) -> McpServeConfig {
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let allow_write = flags.get("allow-write") is Some(_)
  let allow_read_data = flags.get("allow-read-data") is Some(_)
  let audit_reads = flags.get("audit-reads") is Some(_)
  let max_rps = max_rps_flag(flags)
  let reserve = max_rps_reserve_flag(flags)
  if reserve > 0 && max_rps <= 0 {
    fail("--max-rps-reserve requires --max-rps N (N > 0)")
  }
  if reserve > max_rps {
    fail(
      "--max-rps-reserve (\{reserve}) must not exceed --max-rps (\{max_rps})",
    )
  }
  let requested_conns = max_connections_flag(flags)
  // poll_fds supports at most 128 descriptors including the listener.
  let max_connections = if requested_conns <= 0 || requested_conns > 120 {
    if requested_conns > 120 && flags.get("max-connections") is Some(_) {
      warn("mcp: --max-connections capped at 120 (poll descriptor budget)")
    }
    120
  } else {
    requested_conns
  }
  let allow_origins = mcp_parse_origins(flags)
  let auth = if http {
    match AuthConfig::load_result(data_dir) {
      Ok(config) => config
      Err(e) => fail("mcp: \{e}")
    }
  } else {
    AuthConfig::{
      credentials: [],
      tenant_task_caps: [],
      tenant_topic_caps: [],
      tenant_partition_caps: [],
    }
  }
  let auth_enabled = http && auth.required()
  if http {
    if auth_enabled {
      warn(
        "mcp http: authentication ENABLED (\{auth.credentials.length()} credential(s), from \{auth_path(data_dir)}); listener is plaintext — credentials travel in cleartext on this port",
      )
    } else if is_loopback_host(host) {
      warn(
        "mcp http: authentication DISABLED (no credentials in \{auth_path(data_dir)}); bound to loopback, every local connection is trusted — intended for local development",
      )
    } else {
      fail(
        "mcp http: refusing a non-loopback listener (\{host}) without credentials: add auth.json to \{data_dir} or bind 127.0.0.1",
      )
    }
  }
  let limiter = RateLimiter::new()
  limiter.max_rps = max_rps
  limiter.reserve = reserve
  McpServeConfig::{
    data_dir,
    allow_write,
    allow_read_data,
    audit_reads,
    http,
    allow_origins,
    max_connections,
    max_rps,
    max_rps_reserve: reserve,
    auth,
    auth_enabled,
    limiter,
  }
}

///|
fn mcp_serve(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let stdio = flags.get("stdio") is Some(_)
  let listen = flags.get("listen")
  if stdio && listen.is_some() {
    fail("mcp serve: choose exactly one of --stdio or --listen host:port")
  }
  if !stdio && listen is None {
    fail("mcp serve: choose --stdio or --listen host:port")
  }
  if stdio {
    let cfg = mcp_config_from_flags(flags, false, "")
    mcp_serve_stdio(cfg)
  } else {
    let listen = flags.require("listen")
    let (host, port) = parse_listen_addr(listen)
    let cfg = mcp_config_from_flags(flags, true, host)
    mcp_serve_http(cfg, host, port)
  }
}

///|
fn mcp_toml_string(text : String) -> String {
  let sb = StringBuilder::new()
  sb.write_char('"')
  for c in text {
    if c == '"' {
      sb.write_string("\\\"")
    } else if c == '\\' {
      sb.write_string("\\\\")
    } else if c == '\n' {
      sb.write_string("\\n")
    } else if c == '\t' {
      sb.write_string("\\t")
    } else {
      sb.write_char(c)
    }
  }
  sb.write_char('"')
  sb.to_string()
}

///|
/// `moonflux mcp config --client claude|cursor|codex [--url http://...]`.
/// Generates client configuration only; it never embeds a real token (the
/// HTTP form references the MOONFLUX_TOKEN environment variable instead), and
/// refuses URLs that carry userinfo or token-like query parameters.
fn mcp_config(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let client = flags.require("client")
  if client != "claude" && client != "cursor" && client != "codex" {
    fail(
      "mcp config: --client must be claude, cursor or codex (got '\{client}')",
    )
  }
  let name = flags.get("name") |> unwrap_or("moonflux")
  if name.length() == 0 || name.length() > 64 {
    fail("mcp config: --name must be 1..64 characters")
  }
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let allow_write = flags.get("allow-write") is Some(_)
  let allow_read_data = flags.get("allow-read-data") is Some(_)
  let url = flags.get("url")
  match url {
    Some(url) => {
      if !url.has_prefix("http://") && !url.has_prefix("https://") {
        fail("mcp config: --url must be an http:// or https:// endpoint URL")
      }
      if url.contains("@") {
        fail(
          "mcp config: refusing a URL with userinfo; put the token in the Authorization header / MOONFLUX_TOKEN, never in the URL",
        )
      }
      if url.contains("token=") ||
        url.contains("key=") ||
        url.contains("secret=") ||
        url.contains("apikey=") {
        fail(
          "mcp config: refusing a URL that looks like it carries a credential; use the Authorization header / MOONFLUX_TOKEN",
        )
      }
    }
    None => ()
  }
  if client == "codex" {
    let args : Array[String] = [
      "mcp", "serve", "--stdio", "--data-dir", data_dir,
    ]
    if allow_write {
      args.push("--allow-write")
    }
    if allow_read_data {
      args.push("--allow-read-data")
    }
    println("[mcp_servers.\{name}]")
    match url {
      Some(url) => {
        println("url = \{mcp_toml_string(url)}")
        println("bearer_token_env_var = \"MOONFLUX_TOKEN\"")
      }
      None => {
        println("command = \"moonflux\"")
        let quoted : Array[String] = []
        for arg in args {
          quoted.push(mcp_toml_string(arg))
        }
        println("args = [\{quoted.join(", ")}]")
      }
    }
    println("")
    println(
      "# Token handling: never paste a token into this file. For HTTP use",
    )
    println("# MOONFLUX_TOKEN in the environment / your client's secret store.")
    return
  }
  let args : Array[String] = ["mcp", "serve", "--stdio", "--data-dir", data_dir]
  if allow_write {
    args.push("--allow-write")
  }
  if allow_read_data {
    args.push("--allow-read-data")
  }
  let server : Map[String, Json] = Map([])
  match url {
    Some(url) => {
      server["type"] = Json::string("http")
      server["url"] = Json::string(url)
      let headers : Map[String, Json] = Map([])
      // Placeholder only: the client's own environment/config resolves this.
      headers["Authorization"] = Json::string("Bearer ${MOONFLUX_TOKEN}")
      server["headers"] = Json::object(headers)
    }
    None => {
      server["command"] = Json::string("moonflux")
      let args_json : Array[Json] = []
      for arg in args {
        args_json.push(Json::string(arg))
      }
      server["args"] = Json::array(args_json)
    }
  }
  let servers : Map[String, Json] = Map([])
  servers[name] = Json::object(server)
  let root : Map[String, Json] = Map([])
  root["mcpServers"] = Json::object(servers)
  println(Json::object(root).stringify(indent=2))
  println("")
  println(
    "# Token handling: this config stores no token. Set MOONFLUX_TOKEN in",
  )
  println("# the environment or replace the Authorization placeholder in your")
  println("# client's secret store; never commit a real token.")
}
