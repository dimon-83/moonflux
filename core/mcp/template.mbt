// SPDX-License-Identifier: Apache-2.0
// Skill template rendering. A template is an ordinary JSON document in which
// an ENTIRE string value equal to "{{name}}" is replaced by the parameter's
// JSON value (string, number, bool, array or object). There is no expression
// language and no embedded-string substitution: "{{name}}" inside a longer
// string is a literal, not a partial substitution. Anything a template
// produces must still pass the real PipelineSpec / FlowSpec parser — this
// renderer only moves values.

///|
#derive(Debug, Eq)
pub(all) struct TemplateIssue {
  path : String
  code : String
  message : String
}

///|
fn placeholder_name(text : String) -> String? {
  if text.length() < 4 || !text.has_prefix("{{") || !text.has_suffix("}}") {
    return None
  }
  let inner = text[2:text.length() - 2].to_owned()
  if inner.length() == 0 {
    return None
  }
  let first = inner.unsafe_charcode_at(0)
  let first_ok = (first >= 'a' && first <= 'z') ||
    (first >= 'A' && first <= 'Z') ||
    first == '_'
  if !first_ok {
    return None
  }
  for i in 1..<inner.length() {
    let c = inner.unsafe_charcode_at(i)
    let ok = (c >= 'a' && c <= 'z') ||
      (c >= 'A' && c <= 'Z') ||
      (c >= '0' && c <= '9') ||
      c == '_'
    if !ok {
      return None
    }
  }
  Some(inner)
}

///|
fn looks_like_placeholder(text : String) -> Bool {
  text.has_prefix("{{") && text.has_suffix("}}")
}

///|
fn template_path(base : String, key : String) -> String {
  if key.length() > 0 && simple_key(key) {
    "\{base}.\{key}"
  } else {
    "\{base}[\{Json::string(key).stringify()}]"
  }
}

///|
fn render_into(
  template : Json,
  params : Map[String, Json],
  path : String,
  issues : Array[TemplateIssue],
) -> Json {
  match template {
    Object(obj) => {
      let out : Map[String, Json] = {}
      for key, value in obj {
        out[key] = render_into(value, params, template_path(path, key), issues)
      }
      Json::object(out)
    }
    Array(items) => {
      let out : Array[Json] = []
      for i, item in items {
        out.push(render_into(item, params, "\{path}[\{i}]", issues))
      }
      Json::array(out)
    }
    String(text) =>
      match placeholder_name(text) {
        Some(name) =>
          match params.get(name) {
            Some(value) => value
            None => {
              issues.push(TemplateIssue::{
                path,
                code: "missing_field",
                message: "template placeholder {{name}} has no parameter '\{name}'",
              })
              Json::null()
            }
          }
        None => {
          if looks_like_placeholder(text) {
            issues.push(TemplateIssue::{
              path,
              code: "bad_value",
              message: "malformed placeholder '\{text}' (expected {{identifier}})",
            })
          }
          template
        }
      }
    other => other
  }
}

///|
/// Render `template` with `params`. Parameters not referenced by the template
/// are ignored here — the Skill's JSON Schema (`additionalProperties:false`)
/// is what rejects unknown parameters before rendering.
pub fn render_template(
  template : Json,
  params : Json,
) -> Result[Json, Array[TemplateIssue]] {
  let issues : Array[TemplateIssue] = []
  let param_map = match params {
    Object(obj) => obj
    _ => {
      issues.push(TemplateIssue::{
        path: "$",
        code: "bad_type",
        message: "parameters must be a JSON object",
      })
      Map([])
    }
  }
  let rendered = render_into(template, param_map, "$", issues)
  if issues.length() > 0 {
    issues.sort_by(fn(a, b) {
      let c = lex_compare(a.path, b.path)
      if c != 0 {
        c
      } else {
        lex_compare(a.code, b.code)
      }
    })
    Err(issues)
  } else {
    Ok(rendered)
  }
}

///|
/// Every placeholder name referenced by a template, sorted and de-duplicated.
/// Used by tests (and by the generator's cross-check when it can be run) to
/// prove that templates only reference declared parameters.
pub fn template_placeholder_names(template : Json) -> Array[String] {
  let names : Map[String, Bool] = {}
  collect_placeholders(template, names)
  let out : Array[String] = []
  for name, _ in names {
    out.push(name)
  }
  out.sort_by(fn(a, b) { lex_compare(a, b) })
  out
}

///|
fn collect_placeholders(template : Json, names : Map[String, Bool]) -> Unit {
  match template {
    Object(obj) =>
      for _, value in obj {
        collect_placeholders(value, names)
      }
    Array(items) =>
      for item in items {
        collect_placeholders(item, names)
      }
    String(text) =>
      match placeholder_name(text) {
        Some(name) => names[name] = true
        None => ()
      }
    other => ()
  }
}
