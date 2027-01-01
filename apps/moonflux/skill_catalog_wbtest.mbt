// SPDX-License-Identifier: Apache-2.0
// White-box tests for the generated Skill catalog: metadata/guide shape,
// placeholder declarations, example rendering through the REAL parsers, and
// schema refusal of missing/unknown/mistyped parameters.

///|
fn skill_catalog_root() -> Array[Json] {
  let root = @json.parse(skill_catalog_json) catch {
    e => fail("skill catalog is not valid JSON: \{e}")
  }
  match root {
    Object(map) =>
      match map.get("skills") {
        Some(Array(items)) => items
        _ => fail("skill catalog root is missing the skills array")
      }
    _ => fail("skill catalog root must be an object")
  }
}

///|
fn skill_catalog_field(skill : Json, key : String) -> Json {
  match skill {
    Object(map) =>
      match map.get(key) {
        Some(value) => value
        None => fail("skill is missing field \{key}")
      }
    _ => fail("skill entry must be an object")
  }
}

///|
fn skill_catalog_string(skill : Json, key : String) -> String {
  match skill_catalog_field(skill, key) {
    String(text) => text
    _ => fail("skill field \{key} must be a string")
  }
}

///|
fn skill_catalog_properties(schema : Json) -> Map[String, Json] {
  match schema {
    Object(map) =>
      match map.get("properties") {
        Some(Object(props)) => props
        _ => fail("parameters.properties must be an object")
      }
    _ => fail("parameters schema must be an object")
  }
}

///|
fn skill_catalog_required(schema : Json) -> Array[String] {
  match schema {
    Object(map) =>
      match map.get("required") {
        Some(Array(items)) => {
          let out : Array[String] = []
          for item in items {
            match item {
              String(name) => out.push(name)
              _ => fail("parameters.required entries must be strings")
            }
          }
          out
        }
        _ => fail("parameters.required must be an array")
      }
    _ => fail("parameters schema must be an object")
  }
}

///|
fn skill_catalog_examples(skill : Json) -> Array[Json] {
  match skill_catalog_field(skill, "examples") {
    Array(items) => items
    _ => fail("skill examples must be an array")
  }
}

///|
fn skill_catalog_template(skill : Json) -> Json {
  let text = skill_catalog_string(skill, "template")
  @json.parse(text) catch {
    e => fail("skill template is not valid JSON: \{e}")
  }
}

///|
test "skill catalog lists the five skills with declared placeholders" {
  let skills = skill_catalog_root()
  let ids : Array[String] = []
  for skill in skills {
    ids.push(skill_catalog_string(skill, "id"))
    assert_true(skill_catalog_field(skill, "write") is False)
    let kind = skill_catalog_string(skill, "kind")
    let produces = skill_catalog_string(skill, "produces")
    let schema = skill_catalog_field(skill, "parameters")
    let props = skill_catalog_properties(schema)
    let required = skill_catalog_required(schema)
    let examples = skill_catalog_examples(skill)
    match skill_catalog_field(skill, "template") {
      Null => {
        assert_eq(kind, "guide")
        assert_eq(produces, "none")
        assert_eq(examples.length(), 0)
        assert_eq(required.length(), 0)
        assert_eq(props.length(), 0)
      }
      String(_) => {
        assert_eq(kind, "template")
        assert_true(produces == "flow" || produces == "pipeline")
        assert_true(examples.length() > 0)
        let template = skill_catalog_template(skill)
        let placeholders = @mcp.template_placeholder_names(template)
        // Placeholders and required parameters are the same set: every
        // placeholder is declared/required and every required parameter is
        // referenced by the template.
        assert_eq(placeholders.length(), required.length())
        for name in placeholders {
          assert_true(props.contains(name))
          assert_true(required.contains(name))
        }
      }
      _ => fail("skill template must be a string or null")
    }
  }
  assert_eq(ids, [
    "flow_aggregate_window", "flow_consecutive_alert", "operator_selection_guide",
    "pipeline_builtin_rules", "pipeline_troubleshooting",
  ])
}

///|
test "template examples render and pass the real flow and pipeline parsers" {
  for skill in skill_catalog_root() {
    if skill_catalog_string(skill, "kind") == "template" {
      let schema = skill_catalog_field(skill, "parameters")
      let example = skill_catalog_examples(skill)[0]
      assert_eq(@mcp.validate_schema(schema, example).length(), 0)
      let template = skill_catalog_template(skill)
      let rendered = match @mcp.render_template(template, example) {
        Ok(json) => json
        Err(issues) =>
          fail("example did not render (\{issues.length()} issue(s))")
      }
      let text = @mcp.canonical_json(rendered)
      match skill_catalog_string(skill, "produces") {
        "flow" =>
          match @flow.compile_flow_tasks(text) {
            Ok(tasks) => assert_true(tasks.length() > 0)
            Err(issues) =>
              fail(
                "flow example rejected by @flow.compile_flow_tasks (\{issues.length()} issue(s))",
              )
          }
        "pipeline" =>
          match @spec.parse_spec(text) {
            Ok(_) => ()
            Err(errors) =>
              fail(
                "pipeline example rejected by @spec.parse_spec (\{errors.length()} error(s))",
              )
          }
        other => fail("template skill produces unsupported output \{other}")
      }
    }
  }
}

///|
test "schema validation rejects missing, unknown and mistyped parameters" {
  for skill in skill_catalog_root() {
    if skill_catalog_string(skill, "kind") == "template" {
      let schema = skill_catalog_field(skill, "parameters")
      let props = skill_catalog_properties(schema)
      let required = skill_catalog_required(schema)
      let base = match skill_catalog_examples(skill)[0] {
        Object(map) => map
        _ => fail("template example must be a JSON object")
      }
      // Missing required parameter.
      let missing_name = required[0]
      let missing : Map[String, Json] = Map([])
      for key, value in base {
        if key != missing_name {
          missing[key] = value
        }
      }
      let missing_issues = @mcp.validate_schema(schema, Json::object(missing))
      assert_true(
        missing_issues.iter().any(fn(issue) { issue.code == "missing_field" }),
      )
      // Unknown parameter (additionalProperties:false).
      let extra : Map[String, Json] = Map([])
      for key, value in base {
        extra[key] = value
      }
      extra["__unexpected"] = Json::boolean(true)
      let extra_issues = @mcp.validate_schema(schema, Json::object(extra))
      assert_true(
        extra_issues.iter().any(fn(issue) { issue.code == "unknown_field" }),
      )
      // Wrong JSON type for a required string parameter.
      let mut target = ""
      for name in required {
        if target == "" {
          match props.get(name) {
            Some(Object(prop)) =>
              match prop.get("type") {
                Some(String("string")) => target = name
                _ => ()
              }
            _ => ()
          }
        }
      }
      assert_true(target != "")
      let wrong : Map[String, Json] = Map([])
      for key, value in base {
        wrong[key] = value
      }
      wrong[target] = Json::boolean(true)
      let wrong_issues = @mcp.validate_schema(schema, Json::object(wrong))
      assert_true(
        wrong_issues.iter().any(fn(issue) { issue.code == "bad_type" }),
      )
      // Rendering with the missing parameter is refused by the renderer too.
      let template = skill_catalog_template(skill)
      match @mcp.render_template(template, Json::object(missing)) {
        Err(_) => ()
        Ok(_) => fail("missing parameter was rendered instead of rejected")
      }
    }
  }
}
