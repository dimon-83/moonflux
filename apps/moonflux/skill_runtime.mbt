// SPDX-License-Identifier: Apache-2.0
// Skill catalog runtime: the generated `skill_catalog_json` is the single
// source for `moonflux skill ...`, the MCP skill_* tools, resources and the
// `moonflux://skills/<id>` resource. The CLI and MCP share these helpers.

///|
fn skill_catalog_entries() -> Result[Array[Json], String] {
  let parsed = @json.parse(skill_catalog_json) catch {
    e => return Err("skill catalog: invalid JSON: \{e}")
  }
  let skills = match parsed.value("skills") {
    Some(Array(items)) => items
    _ => return Err("skill catalog: missing skills array")
  }
  let out = skills.copy()
  out.sort_by(fn(a, b) {
    let na = match a.value("id") {
      Some(String(s)) => s
      _ => ""
    }
    let nb = match b.value("id") {
      Some(String(s)) => s
      _ => ""
    }
    mcp_lex_compare(na, nb)
  })
  Ok(out)
}

///|
fn skill_string(skill : Json, key : String) -> String {
  match skill.value(key) {
    Some(String(text)) => text
    _ => ""
  }
}

///|
fn skill_kind(skill : Json) -> String {
  skill_string(skill, "kind")
}

///|
fn skill_tool_name(id : String) -> String {
  "moonflux_skill_" + id
}

///|
fn skill_find(id : String) -> Result[Json, String] {
  let skills = match skill_catalog_entries() {
    Ok(skills) => skills
    Err(e) => return Err(e)
  }
  for skill in skills {
    if skill_string(skill, "id") == id {
      return Ok(skill)
    }
  }
  Err(
    "unknown skill '\{id}'; run moonflux skill list (or moonflux_skill_list) to see available skills",
  )
}

///|
fn skill_list_data() -> Result[Json, String] {
  let skills = match skill_catalog_entries() {
    Ok(skills) => skills
    Err(e) => return Err(e)
  }
  let rows : Array[Json] = []
  for skill in skills {
    let row : Map[String, Json] = {}
    row["id"] = Json::string(skill_string(skill, "id"))
    row["version"] = Json::string(skill_string(skill, "version"))
    row["title"] = Json::string(skill_string(skill, "title"))
    row["description"] = Json::string(skill_string(skill, "description"))
    row["when_to_use"] = Json::string(skill_string(skill, "when_to_use"))
    row["kind"] = Json::string(skill_kind(skill))
    row["produces"] = Json::string(skill_string(skill, "produces"))
    row["write"] = Json::boolean(false)
    if skill_kind(skill) == "template" {
      row["tool"] = Json::string(skill_tool_name(skill_string(skill, "id")))
    }
    rows.push(Json::object(row))
  }
  let map : Map[String, Json] = {}
  map["skills"] = Json::array(rows)
  map["count"] = Json::number(rows.length().to_double())
  Ok(Json::object(map))
}

///|
fn skill_describe_data(id : String) -> Result[Json, String] {
  let skill = match skill_find(id) {
    Ok(skill) => skill
    Err(e) => return Err(e)
  }
  let map : Map[String, Json] = {}
  map["id"] = Json::string(skill_string(skill, "id"))
  map["version"] = Json::string(skill_string(skill, "version"))
  map["title"] = Json::string(skill_string(skill, "title"))
  map["description"] = Json::string(skill_string(skill, "description"))
  map["when_to_use"] = Json::string(skill_string(skill, "when_to_use"))
  map["kind"] = Json::string(skill_kind(skill))
  map["produces"] = Json::string(skill_string(skill, "produces"))
  map["write"] = Json::boolean(false)
  match skill.value("parameters") {
    Some(parameters) => map["parameters"] = parameters
    None => map["parameters"] = Json::empty_object()
  }
  match skill.value("examples") {
    Some(examples) => map["examples"] = examples
    None => map["examples"] = Json::array([])
  }
  match skill.value("template") {
    Some(String(text)) => {
      let parsed = @json.parse(text) catch {
        e => return Err("skill '\{id}' template is not valid JSON: \{e}")
      }
      map["template"] = parsed
    }
    Some(Null) | None => ()
    Some(_) => return Err("skill '\{id}' template must be a string or null")
  }
  match skill.value("skill_md") {
    Some(String(markdown)) => map["skill_md"] = Json::string(markdown)
    _ => ()
  }
  if skill_kind(skill) == "template" {
    map["tool"] = Json::string(skill_tool_name(id))
  }
  Ok(Json::object(map))
}

///|
fn skill_markdown(id : String) -> Result[String, String] {
  let skill = match skill_find(id) {
    Ok(skill) => skill
    Err(e) => return Err(e)
  }
  match skill.value("skill_md") {
    Some(String(markdown)) => Ok(markdown)
    _ => Err("skill '\{id}' has no SKILL.md content")
  }
}

///|
fn skill_template_value(skill : Json) -> Result[Json, HostError] {
  match skill.value("template") {
    Some(String(text)) => {
      let template = @json.parse(text) catch {
        e =>
          return Err(
            host_error(
              "internal",
              "skill '\{skill_string(skill, "id")}' template is not valid JSON: \{e}",
            ),
          )
      }
      Ok(template)
    }
    Some(Null) | None =>
      Err(
        host_error(
          "rejected",
          "skill '\{skill_string(skill, "id")}' is a guide: it has no template and no callable skill tool",
        ),
      )
    Some(_) =>
      Err(
        host_error(
          "internal",
          "skill '\{skill_string(skill, "id")}' template must be a string",
        ),
      )
  }
}

///|
/// The read-only Skill tool body: validate parameters against the Skill's
/// schema, render the template, then run the SAME plan path a direct
/// `moonflux_pipeline_plan` / `moonflux_flow_plan` call uses. Never writes.
fn skill_render_and_plan(
  id : String,
  params : Json,
  data_dir : String,
) -> Result[Json, HostError] {
  let skill = match skill_find(id) {
    Ok(skill) => skill
    Err(e) => return Err(host_error("not_found", e))
  }
  let schema = match skill.value("parameters") {
    Some(parameters) => parameters
    None => Json::empty_object()
  }
  let issues = @mcp.validate_schema(schema, params)
  if issues.length() > 0 {
    let first = issues[0]
    return Err(HostError::{
      code: first.code,
      message: first.message,
      path: Some(first.path),
      details: Some(@mcp.issues_to_json(issues)),
    })
  }
  let template = match skill_template_value(skill) {
    Ok(template) => template
    Err(e) => return Err(e)
  }
  let spec = match @mcp.render_template(template, params) {
    Ok(spec) => spec
    Err(issues) => {
      let first = issues[0]
      let details : Array[Json] = []
      for issue in issues {
        let item : Map[String, Json] = {}
        item["path"] = Json::string(issue.path)
        item["code"] = Json::string(issue.code)
        item["message"] = Json::string(issue.message)
        details.push(Json::object(item))
      }
      return Err(HostError::{
        code: first.code,
        message: first.message,
        path: Some(first.path),
        details: Some(Json::array(details)),
      })
    }
  }
  let produces = skill_string(skill, "produces")
  let plan = if produces == "flow" {
    match host_flow_plan(spec, data_dir) {
      Ok(plan) => plan
      Err(e) => return Err(e)
    }
  } else if produces == "pipeline" {
    match host_pipeline_plan(spec, data_dir) {
      Ok(plan) => plan
      Err(e) => return Err(e)
    }
  } else {
    return Err(
      host_error(
        "rejected",
        "skill '\{id}' has unsupported produces value '\{produces}'",
      ),
    )
  }
  let out : Map[String, Json] = {}
  out["skill"] = Json::string(id)
  out["spec"] = spec
  out["plan"] = plan
  Ok(Json::object(out))
}
