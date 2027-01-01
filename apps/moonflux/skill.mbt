// SPDX-License-Identifier: Apache-2.0
// `moonflux skill ...`: inspect, render and export the embedded versioned
// Skill catalog. Rendering validates parameters and the rendered spec with the
// real FlowSpec/PipelineSpec parsers; it never writes applied state.

///|
fn cmd_skill(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("skill: missing verb (list, show, render, export)")
  }
  let verb = argv[0]
  let rest = if argv.length() > 1 {
    argv[1:argv.length()].to_owned()
  } else {
    []
  }
  match verb {
    "list" => skill_cli_list(rest)
    "show" => skill_cli_show(rest)
    "render" => skill_cli_render(rest)
    "export" => skill_cli_export(rest)
    _ =>
      fail("skill: unknown verb '\{verb}' (known: list, show, render, export)")
  }
}

///|
fn skill_entries_or_fail() -> Array[Json] {
  match skill_catalog_entries() {
    Ok(skills) => skills
    Err(e) => fail("skill: \{e}")
  }
}

///|
fn skill_cli_list(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let data = match skill_list_data() {
    Ok(data) => data
    Err(e) => fail("skill list: \{e}")
  }
  if flags.get("json") is Some(_) {
    println(data.stringify(indent=2))
    return
  }
  println("id\tkind\tproduces\ttool\ttitle")
  let skills = match data.value("skills") {
    Some(Array(items)) => items
    _ => []
  }
  for skill in skills {
    let id = skill_string(skill, "id")
    let kind = skill_string(skill, "kind")
    let produces = skill_string(skill, "produces")
    let tool = match skill.value("tool") {
      Some(String(tool)) => tool
      _ => "-"
    }
    println(
      "\{id}\t\{kind}\t\{produces}\t\{tool}\t\{skill_string(skill, "title")}",
    )
  }
}

///|
fn skill_cli_show(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("skill show: missing skill id")
  }
  let flags = parse_flags(argv[1:argv.length()].to_owned())
  let id = argv[0]
  let data = match skill_describe_data(id) {
    Ok(data) => data
    Err(e) => fail("skill show: \{e}")
  }
  if flags.get("json") is Some(_) {
    println(data.stringify(indent=2))
    return
  }
  println("id          \{skill_string(data, "id")}")
  println("version     \{skill_string(data, "version")}")
  println("title       \{skill_string(data, "title")}")
  println("kind        \{skill_string(data, "kind")}")
  println("produces    \{skill_string(data, "produces")}")
  println("write       false")
  match data.value("tool") {
    Some(String(tool)) => println("tool        \{tool}")
    _ => ()
  }
  println("description \{skill_string(data, "description")}")
  println("when_to_use \{skill_string(data, "when_to_use")}")
  println("parameters:")
  match data.value("parameters") {
    Some(parameters) => println(parameters.stringify(indent=2))
    None => ()
  }
  println("examples:")
  match data.value("examples") {
    Some(examples) => println(examples.stringify(indent=2))
    None => ()
  }
}

///|
fn skill_read_params(flags : Flags, id : String) -> Json {
  let inline = flags.get("params")
  let file = flags.get("params-file")
  if inline.is_some() && file.is_some() {
    fail(
      "skill render: pass exactly one of --params JSON or --params-file FILE",
    )
  }
  let text = match inline {
    Some(text) => text
    None =>
      match file {
        Some(path) =>
          match @fs.read_file(path) {
            Ok(bytes) => @utf8.decode_lossy(bytes[0:bytes.length()])
            Err(e) => fail("skill render: read \{path}: \{e}")
          }
        None =>
          fail(
            "skill render: parameters are required (--params JSON or --params-file FILE)",
          )
      }
  }
  let parsed = @json.parse(text) catch {
    e => fail("skill render: parameters for \{id} are not valid JSON: \{e}")
  }
  match parsed {
    Object(_) => parsed
    _ => fail("skill render: parameters for \{id} must be a JSON object")
  }
}

///|
fn skill_cli_render(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("skill render: missing skill id")
  }
  let id = argv[0]
  let flags = parse_flags(argv[1:argv.length()].to_owned())
  let params = skill_read_params(flags, id)
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let data = match skill_render_and_plan(id, params, data_dir) {
    Ok(data) => data
    Err(e) => {
      let path = match e.path {
        Some(path) => " at \{path}"
        None => ""
      }
      fail("skill render: " + e.code + path + ": " + e.message)
    }
  }
  if flags.get("plan") is Some(_) {
    println(data.stringify(indent=2))
  } else {
    match data.value("spec") {
      Some(spec) => println(spec.stringify(indent=2))
      None => fail("skill render: internal error: no spec in result")
    }
  }
}

///|
fn skill_write_export(dir : String, id : String, markdown : String) -> Unit {
  let target_dir = "\{dir}/\{id}"
  match @fs.mkdirs(target_dir) {
    Ok(_) => ()
    Err(e) => fail("skill export: mkdir \{target_dir}: \{e}")
  }
  let path = "\{target_dir}/SKILL.md"
  match @fs.write_file(path, @utf8.encode(markdown)) {
    Ok(_) => ()
    Err(e) => fail("skill export: write \{path}: \{e}")
  }
  println("exported \{id} -> \{path}")
}

///|
fn skill_cli_export(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let all = flags.get("all") is Some(_)
  let dir = flags.get("dir")
  if all {
    let dir = match dir {
      Some(dir) => dir
      None => fail("skill export --all requires --dir DIR")
    }
    for skill in skill_entries_or_fail() {
      let id = skill_string(skill, "id")
      let markdown = match skill_markdown(id) {
        Ok(markdown) => markdown
        Err(e) => fail("skill export: \{e}")
      }
      skill_write_export(dir, id, markdown)
    }
    return
  }
  if argv.length() == 0 {
    fail("skill export: missing skill id (or --all --dir DIR)")
  }
  let id = argv[0]
  let markdown = match skill_markdown(id) {
    Ok(markdown) => markdown
    Err(e) => fail("skill export: \{e}")
  }
  match dir {
    Some(dir) => skill_write_export(dir, id, markdown)
    None => println(markdown)
  }
}
