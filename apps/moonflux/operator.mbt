// SPDX-License-Identifier: Apache-2.0
// operator: the management CLI for operator modules (P5, the first
// slice of the SmartModule-shaped command family from
// docs/cli-roadmap.md §3.2).
//
// Everything here runs the module through the *real* host: the same
// wasmtime adapter, the same ABI v1 handshake, the same init round
// trip that production data-path use performs. A verify that passes
// here is the same verify the broker would do before loading an
// operator — there is no second, softer checker to disagree with.

///|
/// `moonflux operator <verb> [flags]`
fn cmd_operator(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("operator: missing verb (verify, describe, list)")
  }
  let verb = argv[0]
  let rest = if argv.length() > 1 {
    argv[1:argv.length()].to_owned()
  } else {
    []
  }
  match verb {
    "verify" => operator_verify(rest)
    "describe" => operator_describe(rest)
    "list" => operator_list(rest)
    _ =>
      fail("operator: unknown verb '\{verb}' (known: verify, describe, list)")
  }
}

///|
/// Loads and handshakes with a module through the production host.
/// Every failure mode the host can report is surfaced verbatim: a
/// missing export, a wrong ABI version, an import segment (the host
/// instantiates with no imports, so a module wanting WASI is refused),
/// or a file that is not a module at all.
fn operator_load(path : String) -> Result[@operator.OperatorInstance, String] {
  let engine = @wasmtime.operator_engine(fn(path) {
    match @fs.read_file(path) {
      Ok(bytes) => Ok(bytes)
      Err(e) => Err("\{e}")
    }
  })
  let name = match path.rev_split_once("/") {
    Some((_, name)) => name.to_owned()
    None => path
  }
  match
    (engine.instantiate)(@operator.OperatorSpec::{
      name,
      module_path: path,
      budget: Internal,
      config: "{}",
    }) {
    Ok(instance) => Ok(instance)
    Err(e) => Err("\{e}")
  }
}

///|
/// `moonflux operator verify <path.wasm>` — exit 0 iff the module
/// loads, speaks ABI v1, and accepts an empty init config.
fn operator_verify(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let path = flags.require("file")
  match operator_load(path) {
    Ok(instance) => {
      // verify proves the module loads and speaks the ABI; it also
      // times one empty batch, because "it loads" and "it is fast
      // enough to sit in a data path" are different questions and an
      // operator should see both. The number is reported, never a
      // pass/fail gate (README 决策 33).
      let empty : Array[@protocol.Record] = []
      let started = @env.now().reinterpret_as_int64()
      match (instance.process)(empty) {
        Ok(_) => ()
        Err(e) => fail("verify: the module refused an empty batch: \{e}")
      }
      let elapsed = @env.now().reinterpret_as_int64() - started
      let elapsed_ms = (if elapsed < 0L { 0L } else { elapsed }).to_int()
      println("ok: \{path} speaks ABI v1 and accepted init")
      println(
        "timing: one empty batch took \{elapsed_ms}ms (internal hint \{@operator.call_timeout_hint_ms(Internal)}ms; reported, not enforced)",
      )
      (instance.close)()
      cli_exit(0)
    }
    Err(e) => fail("verify: \{e}")
  }
}

///|
/// The embedded catalog (generated from apps/operator-*/operator.json).
fn operator_catalog_entries() -> Array[Json] {
  let parsed = @json.parse(operator_catalog_json) catch {
    e => fail("operator catalog: \{e}")
  }
  match parsed.value("operators") {
    Some(Array(items)) => items
    _ => []
  }
}

///|
fn operator_catalog_string(entry : Json, key : String) -> String {
  match entry.value(key) {
    Some(String(text)) => text
    _ => ""
  }
}

///|
fn operator_catalog_entry_for_package(package_name : String) -> Json? {
  for entry in operator_catalog_entries() {
    if operator_catalog_string(entry, "package") == package_name {
      return Some(entry)
    }
  }
  None
}

///|
/// Resolves `std.threshold-run@1.0.0` (version optional) to a catalog entry.
fn operator_catalog_find(spec : String) -> Result[Json, String] {
  let (id, want_version) = match spec.rev_split_once("@") {
    Some((id, version)) => (id.to_owned(), Some(version.to_owned()))
    None => (spec, None)
  }
  for entry in operator_catalog_entries() {
    if operator_catalog_string(entry, "id") != id {
      continue
    }
    match want_version {
      Some(v) =>
        if operator_catalog_string(entry, "version") == v {
          return Ok(entry)
        }
      None => return Ok(entry)
    }
  }
  Err(
    "unknown operator '\{spec}'; run: moonflux operator list to see registered id@version values",
  )
}

///|
/// True when the catalog entry names an operator compiled into this
/// binary as a native operator. The manifest/catalog `runtime` field is
/// honoured when present ("native" or "both"); an older catalog without
/// the field falls back to the compiled-in registry, which is the only
/// authority on what this binary can actually run.
fn operator_native_available(entry : Json) -> Bool {
  let compiled = @native_op.native_operator_supported(
    operator_catalog_string(entry, "id"),
    operator_catalog_string(entry, "version"),
  )
  match operator_catalog_string(entry, "runtime") {
    "" | "native" | "both" => compiled
    _ => false
  }
}

///|
/// How `operator list`/`describe` labels the runtime of a catalog entry.
fn operator_runtime_label(entry : Json) -> String {
  if operator_native_available(entry) {
    "builtin"
  } else {
    "wasm"
  }
}

///|
fn operator_wasm_path(entry : Json) -> Result[String, String] {
  let package_name = operator_catalog_string(entry, "package")
  let artifact = operator_catalog_string(entry, "artifact")
  let pkg_dir = match package_name.rev_split_once("/") {
    Some((_, last)) => last.to_owned()
    None => package_name
  }
  let explicit = @env.get_env_var("MOONFLUX_OPERATORS_DIR")
  let dirs : Array[String] = match explicit {
    Some(dir) => [dir]
    None => ["_build/wasm/debug/build/apps", "_build/wasm/release/build/apps"]
  }
  let searched : Array[String] = []
  for dir in dirs {
    let path = "\{dir}/\{pkg_dir}/\{artifact}"
    searched.push(path)
    match @fs.exists(path) {
      Ok(true) => return Ok(path)
      _ => ()
    }
  }
  // No explicit dir and no repository build: the operators embedded in this
  // binary (mooncakes install) are extracted to the per-version cache.
  if explicit is None {
    match embedded_operators_dir() {
      Ok(dir) => {
        let path = "\{dir}/\{pkg_dir}/\{artifact}"
        searched.push(path)
        match @fs.exists(path) {
          Ok(true) => return Ok(path)
          _ => ()
        }
      }
      Err(e) => searched.push("embedded operators: \{e}")
    }
  }
  Err(
    "operator artifact for \{operator_catalog_string(entry, "id")}@\{operator_catalog_string(entry, "version")} not found (searched: \{searched.join(", ")})",
  )
}

///|
/// Human-readable state capability line for a catalog-resolved describe:
/// whether the state is keyed, the current state encoding generation, and
/// whether the operator implements the event-time key TTL contract
/// (`state.ttl` in the manifest/catalog, the TTL_CAPABLE table in
/// tools/gen_operator_catalog.py).
fn operator_state_label(entry : Json) -> String {
  let state = match entry.value("state") {
    Some(Object(obj)) => obj
    _ => return "state       keyed=false; encodingVersion=0; ttl=unsupported"
  }
  let keyed = match state.get("keyed") {
    Some(True) => true
    _ => false
  }
  let encoding = match state.get("encodingVersion") {
    Some(Number(n, ..)) => n.to_int64().to_string()
    _ => "0"
  }
  let ttl = match state.get("ttl") {
    Some(True) => "supported"
    _ => "unsupported"
  }
  "state       keyed=\{keyed}; encodingVersion=\{encoding}; ttl=\{ttl}"
}

///|
/// `moonflux operator describe <path.wasm>` — what the host learned:
/// ABI version, the budget envelope a data-path deployment would use,
/// and the file's size. Budget numbers come from core/operator (the
/// same constants the runtime enforces), so they cannot drift from it.
/// A catalog-resolved describe (`--operator <id>[@version]`, builtin or
/// wasm) also prints the operator's declared state capability; a `--file`
/// describe has no catalog entry and therefore prints no state line.
fn operator_describe(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  // Resolve the catalog entry when describing by id. `--file` describes a
  // concrete wasm module with no catalog entry, so no state line is printed.
  let entry : Json? = if flags.get("file") is None {
    match flags.get("operator") {
      Some(spec) =>
        match operator_catalog_find(spec) {
          Ok(entry) => Some(entry)
          Err(e) => fail("describe: \{e}")
        }
      None => None
    }
  } else {
    None
  }
  // A builtin has no artifact to load: describe what the binary carries.
  // --file still describes a concrete wasm module, builtin or not.
  match entry {
    Some(e) if operator_native_available(e) => {
      println("module      builtin (compiled into this moonflux binary)")
      println(
        "operator    \{operator_catalog_string(e, "id")}@\{operator_catalog_string(e, "version")}",
      )
      println("runtime     native")
      println(operator_state_label(e))
      println(
        "chunk       up to \{op_batch_records()} records per call (MOONFLUX_OP_BATCH_RECORDS; default \{DEFAULT_OP_BATCH_RECORDS})",
      )
      println(
        "budget      no wasm fuel meter: a native operator is trusted platform code, reviewed and tested like the rest of the host",
      )
      println(
        "note        config is validated at apply time; an unknown id, a non-builtin id or a rejected config never reaches a stream",
      )
      cli_exit(0)
    }
    _ => ()
  }
  let path = match flags.get("file") {
    Some(path) => path
    None =>
      match entry {
        Some(e) =>
          match operator_wasm_path(e) {
            Ok(path) => path
            Err(e) => fail("describe: \{e}")
          }
        None =>
          fail("describe: pass --file <path.wasm> or --operator <id>[@version]")
      }
  }
  let size = match @fs.exists(path) {
    Ok(true) =>
      match @fs.read_file(path) {
        Ok(bytes) => bytes.length()
        Err(e) => fail("describe: \{e}")
      }
    _ => fail("describe: no such file \{path}")
  }
  let instance = match operator_load(path) {
    Ok(instance) => instance
    Err(e) => fail("describe: \{e}")
  }
  println("module      \{path}")
  println("size        \{size} bytes")
  println(
    "abi_version \{instance.abi_version} (host speaks \{@operator.ABI_VERSION})",
  )
  match entry {
    Some(e) => println(operator_state_label(e))
    None => ()
  }
  println(
    "budget      internal: \{@operator.max_records_per_call(Internal)} records / \{@operator.fuel_per_call(Internal)} fuel per call",
  )
  println(
    "budget      user: \{@operator.max_records_per_call(User)} records / \{@operator.fuel_per_call(User)} fuel",
  )
  println(
    "budget      tenant: \{@operator.max_records_per_call(Tenant)} records / \{@operator.fuel_per_call(Tenant)} fuel",
  )
  println(
    "wall clock  report-only thresholds (not enforcement): internal \{@operator.call_timeout_hint_ms(Internal)}ms / user \{@operator.call_timeout_hint_ms(User)}ms / tenant \{@operator.call_timeout_hint_ms(Tenant)}ms",
  )
  println(
    "note        fuel is the reproducible budget; a wall-clock gate would make the same batch pass or fail by machine load (README 决策 33)",
  )
  (instance.close)()
  cli_exit(0)
}

///|
/// `moonflux operator list [--dir DIR]` — the operator artifacts the
/// repo has built, each verified through the host so the listing shows
/// health, not just filenames.
fn operator_list(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  // --dir wins; otherwise an installed wrapper's MOONFLUX_OPERATORS_DIR is
  // the same directory `operator_wasm_path` resolves catalog entries from,
  // so `operator list` works outside the repository checkout too. A
  // mooncakes install may have no wasm artifact for a builtin operator at
  // all: that is reported from the catalog below, not treated as an error.
  let dir : String? = match flags.get("dir") {
    Some(dir) => Some(dir)
    None =>
      match @env.get_env_var("MOONFLUX_OPERATORS_DIR") {
        Some(dir) => Some(dir)
        None => {
          let repo_dir = "_build/wasm/debug/build/apps"
          match @fs.exists(repo_dir) {
            Ok(true) => Some(repo_dir)
            _ =>
              match embedded_operators_dir() {
                Ok(d) => Some(d)
                Err(_) => None
              }
          }
        }
      }
  }
  let printed : Map[String, Bool] = {}
  match dir {
    Some(d) =>
      match @fs.list_dir(d) {
        Ok(entries) =>
          for entry in entries {
            if !entry.has_prefix("operator-") {
              continue
            }
            let path = "\{d}/\{entry}/\{entry}.wasm"
            match @fs.exists(path) {
              Ok(true) => {
                let catalog = operator_catalog_entry_for_package(
                  "apps/\{entry}",
                )
                let builtin = match catalog {
                  Some(c) => operator_native_available(c)
                  None => false
                }
                let status = if builtin {
                  "builtin"
                } else {
                  match operator_load(path) {
                    Ok(instance) => {
                      (instance.close)()
                      "ok"
                    }
                    Err(e) => "unusable: \{e}"
                  }
                }
                let extra = match catalog {
                  Some(c) =>
                    "\{operator_catalog_string(c, "id")}@\{operator_catalog_string(c, "version")}\t\{operator_catalog_string(c, "category")}\t\{operator_runtime_label(c)}"
                  None => "-\t-\t-"
                }
                println("\{entry}\t\{status}\t\{extra}")
                printed[entry] = true
              }
              _ => ()
            }
          }
        Err(_) => ()
      }
    None => ()
  }
  // Builtin operators are compiled in: they are listed even when there is
  // no wasm artifact directory (a fresh mooncakes install) and are never
  // required to appear in the extracted cache.
  for c in operator_catalog_entries() {
    if operator_native_available(c) {
      let package_name = operator_catalog_string(c, "package")
      let entry = match package_name.rev_split_once("/") {
        Some((_, last)) => last.to_owned()
        None => package_name
      }
      if !printed.contains(entry) {
        printed[entry] = true
        println(
          "\{entry}\tbuiltin\t\{operator_catalog_string(c, "id")}@\{operator_catalog_string(c, "version")}\t\{operator_catalog_string(c, "category")}\tbuiltin",
        )
      }
    }
  }
  cli_exit(0)
}
