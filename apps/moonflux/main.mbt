// SPDX-License-Identifier: Apache-2.0
// moonflux — single binary, multiple subcommands (P0 minimal loop).
//
//   moonflux produce --topic T --file F [--data-dir D | --remote host:port]
//   moonflux consume --topic T [--from N] [--data-dir D | --remote host:port]
//   moonflux serve   --data-dir D --listen host:port
//
// Data layout: <data-dir>/topics/<topic>/partition-0.log — the
// segment file is a concatenation of wire-protocol batch frames
// (core/protocol), so files and network share one framing.

///|
extern "C" fn cli_exit(code : Int32) -> Unit = "exit"

///|
/// Prints and exits; typed as `T` so call sites may use it in
/// position of any expected value (exit never returns).
fn[T] fail(msg : String) -> T {
  // diagnostics belong on stderr: stdout carries data (records,
  // listings) that callers parse, and mixing the two is how a report
  // about a failure ends up looking like a record
  let bytes = @utf8.encode("error: \{msg}")
  cli_eprint(bytes, bytes.length())
  cli_exit(1)
  abort("unreachable")
}

///|
extern "C" fn flush_streams() -> Unit = "mf_cli_flush"

///|
#borrow(buf)
extern "C" fn cli_eprint(buf : Bytes, len : Int32) -> Unit = "mf_cli_eprint"

///|
extern "C" fn cli_pid() -> Int32 = "mf_cli_pid"

///|
extern "C" fn cli_install_term_handler() -> Unit = "mf_cli_install_term_handler"

///|
extern "C" fn cli_term_requested() -> Int32 = "mf_cli_term_requested"

///|
#borrow(prog, argv_flat)
extern "C" fn cli_spawn(prog : Bytes, argv_flat : Bytes) -> Int32 = "mf_cli_spawn"

///|
#borrow(prog, argv_flat, stderr_path)
extern "C" fn cli_spawn_to(
  prog : Bytes,
  argv_flat : Bytes,
  stderr_path : Bytes,
) -> Int32 = "mf_cli_spawn_to"

///|
extern "C" fn cli_kill(pid : Int32, sig : Int32) -> Int32 = "mf_cli_kill"

///|
extern "C" fn cli_reap(pid : Int32) -> Int64 = "mf_cli_reap"

///|
extern "C" fn cli_set_child_limits(
  cpu_seconds : Int32,
  open_files : Int32,
  memory_mb : Int32,
) = "mf_cli_set_child_limits"

///|
/// Writes one diagnostic line to stderr, flushed. Stdout carries data
/// (records) in the CLI's streaming commands and is parsed by column,
/// so anything explanatory must not land there.
fn warn(msg : String) -> Unit {
  let bytes = @utf8.encode(msg[0:msg.length()])
  cli_eprint(bytes, bytes.length())
  log_otlp_capture("WARN", msg)
}

///|
/// Prints one operator-facing line and flushes it. Used by the
/// long-lived node processes (serve / spu / sc): their output is
/// read while they run, and a signal can stop them between lines.
fn note(msg : String) -> Unit {
  println(msg)
  flush_streams()
  log_otlp_capture("INFO", msg)
}

///|
fn usage() -> Unit {
  println("usage: moonflux <command> [flags]")
  println("")
  println("commands:")
  println("  version  — print the moonflux version")
  println(
    "  produce  --topic T --file F [--key K | --key-separator S] [--partition N] [--data-dir D] [--remote host:port] [--traceparent V] [--tracestate V] [--baggage V] [--acks leader|quorum|all [--wait-ms N]] [--wait-committed [--wait-ms N]]   (default ack: leader-local fsync, acks=1)",
  )
  println(
    "  consume  --topic T [--from N] [--partition N] [--group G [--member M] [--follow] [--commit-ms N]] [--data-dir D] [--remote host:port]",
  )
  println(
    "  serve    --data-dir D --listen host:port [--max-connections N] [--max-rps N] [--max-rps-reserve N]",
  )
  println(
    "  spu      --id A --listen host:port [--data-dir D] [--sc host:port] [--max-connections N] [--max-rps N] [--max-rps-reserve N]",
  )
  println(
    "  sc       --listen host:port [--data-dir D] [--max-connections N] [--max-rps N] [--max-rps-reserve N]",
  )
  println("  topic    create|alter|list|delete --name T ...")
  println(
    "  state    migrate --from-topic A --to-topic B --remote SC [--dry-run]",
  )
  println(
    "  gateway  --listen host:port --ha-dir DIR [--max-connections N]  (stable TCP entry to the active SC; not a VIP)",
  )
  println(
    "  webhook  --listen host:port --topic T (--data-dir D | --control SC) [--secret S] [--path /webhook] [--format json|ndjson|raw]",
  )
  println(
    "  ws-server --listen host:port --topic T (--data-dir D | --control SC) [--secret S] [--path /ws] [--ack]",
  )
  println(
    "  ws-push   --listen host:port --topic T (--data-dir D | --control SC) [--secret S] [--path /ws] [--from end|beginning|offset:N] [--frame binary|text]",
  )
  println("  group    list|describe|commit --remote host:port ...")
  println("  function-set create|get|list|delete ...")
  println("  operator verify|describe|list ...")
  println(
    "  pipeline apply|plan|run|list|delete|batch|stages -f spec.json ... (run: --metrics-listen host:port, --alert-rules FILE, --otlp-endpoint URL [--trace-sample 0..100] [--otlp-timeout-ms N]; batch --spec spec.json [--trace] [--no-fsync]; stages --stages N [--targets a,b] [--data-plane local|cluster] [--format plan|set]; runner --cluster-data)",
  )
  println(
    "  observe  serve|sc|spu|runner|pipeline run accept --log-otlp-endpoint URL [--log-otlp-timeout-ms N] (OTLP/HTTP JSON diagnostics)",
  )
  println("  flow     plan|apply|list|run -f flow.json ...")
  println(
    "  mcp      serve --stdio | --listen host:port [--data-dir D] [--allow-write] [--allow-read-data] [--audit-reads] [--allow-origin LIST] [--max-connections N] [--max-rps N] [--max-rps-reserve N]; config --client claude|cursor|codex [--url URL]",
  )
  println("  skill    list|show|render|export ...")
  println("  run      list --remote host:port [--wide]")
  println("  profile  add|list|use|remove ...")
  println("  partition list --topic T --remote host:port")
  println(
    "  doctor   — the platform facts behind durability and sandbox claims",
  )
  println(
    "  benchmark produce|consume|latency --topic T [--data-dir D | --remote host:port] ...",
  )
  println(
    "  cluster  nodes|status|leader|offsets|segments|compact|drain|spu ...",
  )
  cli_exit(1)
}

///|
/// Parsed `--flag value` / `--flag=value` command line.
struct Flags {
  map : Map[String, String]
}

///|
fn Flags::get(self : Flags, name : String) -> String? {
  self.map.get(name)
}

///|
fn Flags::require(self : Flags, name : String) -> String {
  match self.map.get(name) {
    Some(value) => value
    None => {
      println("error: missing required flag --\{name}")
      cli_exit(1)
      abort("unreachable")
    }
  }
}

///|
/// Flags that mean "present", not "present with a value". Consuming
/// the next argument as their value would silently eat a real flag:
/// `--committed --remote X` used to become a *local* consume of the
/// default data dir, because `--remote` became committed's value and
/// the remote branch never ran — order-dependent behavior no gate ever
/// saw, because every gate happened to write its booleans last
/// (P18/T76).
fn flag_is_boolean(name : String) -> Bool {
  name == "committed" ||
  // C3 opt-in read visibility: a switch, not a value
  name == "read-committed" ||
  name == "follow" ||
  name == "verify" ||
  name == "ws" ||
  name == "tls-require-client" ||
  // P36: a boolean flag that is NOT in this set swallows the next argument —
  // `--resume --state-remote X` would have read "resume=--state-remote" and
  // dropped the address (the P18 lesson, which this list exists to keep)
  name == "resume" ||
  // cluster-data data plane on a worker that still keeps a local task set and
  // run log: a switch, not a value
  name == "cluster-data" ||
  // the produce ack/wait pair: without this entry `--wait-committed`
  // would swallow the following `--wait-ms`
  name == "wait-committed" ||
  name == "set" ||
  name == "replace" ||
  name == "ha" ||
  name == "force" ||
  // operator leadership drain: both are switches, not value flags
  name == "wait" ||
  name == "cancel" ||
  name == "status" ||
  // automatic balance: --auto selects the planner, --dry-run prints its plan
  name == "auto" ||
  name == "leaders" ||
  name == "repair" ||
  name == "dry-run" ||
  // scheduled cron tasks: group sources drain the current HW and exit
  name == "drain" ||
  name == "json" ||
  // wide run listing: placement columns are a switch, not a value
  name == "wide" ||
  // inbound ws receiver: --ack asks it to answer every accepted message
  name == "ack" ||
  // offline columnar batch mode: trace prints phase timings; --no-fsync is
  // an explicit opt-out of the durable write barrier (default remains durable)
  name == "trace" ||
  name == "no-fsync" ||
  // MCP server/client-config switches and Skill cursor-free options
  name == "stdio" ||
  name == "allow-write" ||
  name == "allow-read-data" ||
  name == "audit-reads" ||
  name == "all" ||
  name == "plan"
}

///|
fn parse_flags(argv : Array[String]) -> Flags {
  // single-dash aliases for the flags humans actually type
  fn canonical(body : String) -> String {
    match body {
      "f" => "file"
      "t" => "topic"
      "d" => "data-dir"
      other => other
    }
  }

  let map : Map[String, String] = {}
  let mut i = 0
  while i < argv.length() {
    let arg = argv[i]
    if arg.has_prefix("-") &&
      arg.length() > 1 &&
      !(arg.has_prefix("--") && arg.length() == 2) {
      let body = if arg.has_prefix("--") {
        canonical(arg[2:arg.length()].to_owned())
      } else {
        canonical(arg[1:arg.length()].to_owned())
      }
      if body.contains("=") {
        match body.split_once("=") {
          Some((name, value)) => map[name.to_owned()] = value.to_owned()
          None => ()
        }
        i += 1
      } else if flag_is_boolean(body) {
        map[body] = ""
        i += 1
      } else if i + 1 < argv.length() {
        map[body] = argv[i + 1]
        i += 2
      } else {
        map[body] = ""
        i += 1
      }
    } else {
      i += 1
    }
  }
  Flags::{ map, }
}

///|
fn main {
  let args = @env.args()
  // `moonflux --version` / `moonflux -version` is a flag, not a command.
  for arg in args {
    if arg == "--version" {
      println("moonflux \{MOONFLUX_VERSION}")
      cli_exit(0)
    }
  }
  // the runtime may or may not include the program name as args[0]:
  // find the first argument that names a subcommand
  fn is_command(text : String) -> Bool {
    text == "produce" ||
    text == "consume" ||
    text == "serve" ||
    text == "pipeline" ||
    text == "run" ||
    text == "spu" ||
    text == "sc" ||
    text == "gateway" ||
    text == "webhook" ||
    text == "ws-server" ||
    text == "ws-push" ||
    text == "cluster" ||
    text == "topic" ||
    text == "state" ||
    text == "function-set" ||
    text == "group" ||
    text == "operator" ||
    text == "flow" ||
    text == "mcp" ||
    text == "skill" ||
    text == "benchmark" ||
    text == "profile" ||
    text == "partition" ||
    text == "doctor" ||
    text == "runner" ||
    text == "task" ||
    text == "version"
  }

  let start = if args.length() > 0 && is_command(args[0]) {
    0
  } else if args.length() > 1 && is_command(args[1]) {
    1
  } else {
    -1
  }
  // Every command needs at least one argument — a bare `moonflux produce` is
  // a typo, and usage is the right answer to a typo. `doctor` is the single
  // exception: its whole answer fits in no arguments (P34), and demanding a
  // dummy flag to read a platform fact would be ceremony.
  let bare_ok = start >= 0 &&
    (args[start] == "doctor" || args[start] == "version")
  if start < 0 || (args.length() <= start + 1 && !bare_ok) {
    usage()
  }
  let cmd = args[start]
  let rest = args[start + 1:args.length()].to_owned()
  match cmd {
    "produce" => cmd_produce(rest)
    "consume" => cmd_consume(rest)
    "serve" => cmd_serve(rest)
    "pipeline" => cmd_pipeline(rest)
    "run" => cmd_run(rest)
    "spu" => cmd_spu(rest)
    "sc" => cmd_sc(rest)
    "gateway" => cmd_gateway(rest)
    "webhook" => cmd_webhook(rest)
    "ws-server" => cmd_ws_server(rest)
    "ws-push" => cmd_ws_push(rest)
    "cluster" => cmd_cluster(rest)
    "topic" => cmd_topic(rest)
    "state" => cmd_state(rest)
    "function-set" => cmd_function_set(rest)
    "group" => cmd_group(rest)
    "operator" => cmd_operator(rest)
    "flow" => cmd_flow(rest)
    "mcp" => cmd_mcp(rest)
    "skill" => cmd_skill(rest)
    "benchmark" => cmd_benchmark(rest)
    "profile" => cmd_profile(rest)
    "partition" => cmd_partition(rest)
    "doctor" => cmd_doctor(rest)
    "runner" => cmd_runner(rest)
    "task" => cmd_task(rest)
    "version" => cmd_version(rest)
    _ => usage()
  }
}

///|
/// The single version fact for the CLI. `VERSION` at the repository root is
/// what a release archive carries; `scripts/package-release.sh` refuses to
/// package a binary whose reported version does not match that file.
const MOONFLUX_VERSION : String = "0.1.10"

///|
/// `moonflux version` — the installed wrapper sets MOONFLUX_VERSION_FILE to
/// the active release's VERSION file so an upgraded install reports its own
/// label; a source-tree binary falls back to the compiled-in constant.
fn cmd_version(_argv : Array[String]) -> Unit {
  let mut shown = MOONFLUX_VERSION
  match @env.get_env_var("MOONFLUX_VERSION_FILE") {
    Some(path) =>
      match @fs.read_file(path) {
        Ok(bytes) => {
          let text = @utf8.decode_lossy(bytes[0:bytes.length()])
            .trim()
            .to_owned()
          if text.length() > 0 {
            shown = text
          }
        }
        Err(_) => ()
      }
    None => ()
  }
  println("moonflux \{shown}")
  cli_exit(0)
}

///|
/// Topic names are path components. The whitelist lives in core/spec
/// (single truth, golden rule 7) so CLI-created topics and
/// spec-validated topics can never diverge; it keeps the data dir
/// traversal-proof.
fn valid_topic(topic : String) -> Bool {
  @spec.valid_topic_name(topic)
}

///|
/// The credential this process presents, from `--token` or the
/// environment. Read here, in the app layer, because the kernel's client
/// takes tokens as parameters — a library that read an env var would
/// make every embedding of it a security decision its user did not make.
fn client_token(flags : Flags) -> String? {
  match flags.get("token") {
    Some(token) => Some(token)
    None => @env.get_env_var("MOONFLUX_TOKEN")
  }
}

///|
/// Splits "host:port" (IPv4/name only for P1).
fn parse_listen_addr(addr : String) -> (String, Int32) {
  match addr.rev_split_once(":") {
    Some((host, port)) =>
      match
        (Ok(@string.parse_int(port[0:port.length()])) catch { e => Err(e) }) {
        Ok(port) => (host.to_owned(), port)
        Err(_) => fail("bad port in --listen/--remote \{addr}")
      }
    None => fail("expected host:port, got \{addr}")
  }
}

///|
/// `moonflux doctor` — the platform facts that other claims rest on, read
/// from the RUNNING binary instead of from a document.
///
/// It exists because of one specific footnote: docs/production-readiness.md
/// used to say that macOS `fsync` only reaches the drive cache, which made
/// "ack means durable" true on Linux and approximately true on macOS. That is
/// now a syscall choice (F_FULLFSYNC), and a syscall choice nobody can query
/// is a choice nobody can check — so the storage gate asks this command what
/// the binary does, on whichever platform it is running.
fn cmd_doctor(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let (flush, wasmtime) = doctor_facts()
  if flags.get("json") is Some(_) {
    let root : Map[String, Json] = {}
    root["flush"] = Json::string(flush)
    root["wasmtime_lib"] = Json::string(wasmtime)
    println(Json::object(root).stringify(indent=2))
    return
  }
  println("flush        \{flush}")
  println("wasmtime-lib \{wasmtime}")
}
