// SPDX-License-Identifier: Apache-2.0
// The JSON Schema subset used for tool arguments and Skill parameters.
//
// Supported keywords: type (single name or array), properties, required,
// additionalProperties (false or a schema), enum, minimum, maximum, minLength,
// maxLength, minItems, maxItems, items. That is exactly what the fixed tool
// schemas and the generated Skill manifests use; composition keywords and
// $ref are rejected at generation time rather than half-interpreted here.
// Validation is pure and deterministic: all failures are collected in a
// canonical order (path, code).

///|
#derive(Debug, Eq)
pub(all) struct SchemaIssue {
  path : String
  code : String
  message : String
}

///|
fn simple_key(key : String) -> Bool {
  let n = key.length()
  if n == 0 {
    return false
  }
  for i in 0..<n {
    let c = key.unsafe_charcode_at(i)
    let ok = (c >= 'a' && c <= 'z') ||
      (c >= 'A' && c <= 'Z') ||
      (c >= '0' && c <= '9') ||
      c == '_' ||
      c == '-'
    if !ok {
      return false
    }
  }
  true
}

///|
fn object_child(path : String, key : String) -> String {
  if simple_key(key) {
    "\{path}.\{key}"
  } else {
    "\{path}[\{Json::string(key).stringify()}]"
  }
}

///|
fn array_child(path : String, index : Int32) -> String {
  "\{path}[\{index}]"
}

///|
fn matches_type(kind : String, value : Json) -> Bool {
  match kind {
    "object" => value is Object(_)
    "array" => value is Array(_)
    "string" => value is String(_)
    "boolean" => value is True || value is False
    "null" => value is Null
    "number" => value is Number(_, ..)
    "integer" =>
      match value {
        Number(n, ..) => n == n.to_int().to_double()
        _ => false
      }
    _ => false
  }
}

///|
fn position(value : Json) -> Int32 {
  match value {
    String(s) => {
      let mut n = 0
      for c in s {
        let _ = c
        n = n + 1
      }
      n
    }
    _ => 0
  }
}

///|
fn schema_type_matches(type_schema : Json, value : Json) -> Bool {
  match type_schema {
    String(kind) => matches_type(kind, value)
    Array(kinds) => {
      let mut ok = false
      for kind in kinds {
        match kind {
          String(name) => if matches_type(name, value) { ok = true }
          _ => ()
        }
      }
      ok
    }
    _ => true
  }
}

///|
/// Validate `value` against `schema`, collecting every failure under `path`.
pub fn validate_schema(
  schema : Json,
  value : Json,
  path~ : String = "$",
) -> Array[SchemaIssue] {
  let issues : Array[SchemaIssue] = []
  validate_into(schema, value, path, issues)
  issues.sort_by(fn(a, b) {
    let c = lex_compare(a.path, b.path)
    if c != 0 {
      c
    } else {
      lex_compare(a.code, b.code)
    }
  })
  issues
}

///|
fn validate_into(
  schema : Json,
  value : Json,
  path : String,
  issues : Array[SchemaIssue],
) -> Unit {
  let obj = match schema {
    Object(obj) => obj
    _ => {
      issues.push(SchemaIssue::{
        path,
        code: "invalid_schema",
        message: "schema must be an object",
      })
      return
    }
  }
  // type
  match obj.get("type") {
    None => ()
    Some(type_schema) =>
      if !schema_type_matches(type_schema, value) {
        issues.push(SchemaIssue::{
          path,
          code: "bad_type",
          message: "expected type \{type_schema.stringify()}, got \{json_type_name(value)}",
        })
      }
  }
  // enum
  match obj.get("enum") {
    Some(Array(allowed)) => {
      let mut hit = false
      for candidate in allowed {
        if canonical_json(candidate) == canonical_json(value) {
          hit = true
        }
      }
      if !hit {
        issues.push(SchemaIssue::{
          path,
          code: "bad_value",
          message: "value is not one of the allowed enum values",
        })
      }
    }
    _ => ()
  }
  match value {
    String(_) => {
      let len = position(value)
      match obj.get("minLength") {
        Some(Number(minimum, ..)) =>
          if len.to_double() < minimum {
            issues.push(SchemaIssue::{
              path,
              code: "bad_value",
              message: "string is shorter than minLength \{minimum.to_int()}",
            })
          }
        _ => ()
      }
      match obj.get("maxLength") {
        Some(Number(maximum, ..)) =>
          if len.to_double() > maximum {
            issues.push(SchemaIssue::{
              path,
              code: "limit_exceeded",
              message: "string exceeds maxLength \{maximum.to_int()}",
            })
          }
        _ => ()
      }
    }
    Number(n, ..) => {
      match obj.get("minimum") {
        Some(Number(minimum, ..)) =>
          if n < minimum {
            issues.push(SchemaIssue::{
              path,
              code: "bad_value",
              message: "number is below minimum \{Json::number(minimum).stringify()}",
            })
          }
        _ => ()
      }
      match obj.get("maximum") {
        Some(Number(maximum, ..)) =>
          if n > maximum {
            issues.push(SchemaIssue::{
              path,
              code: "bad_value",
              message: "number is above maximum \{Json::number(maximum).stringify()}",
            })
          }
        _ => ()
      }
    }
    Array(items) => {
      match obj.get("minItems") {
        Some(Number(minimum, ..)) =>
          if items.length().to_double() < minimum {
            issues.push(SchemaIssue::{
              path,
              code: "bad_value",
              message: "array has fewer than minItems \{minimum.to_int()}",
            })
          }
        _ => ()
      }
      match obj.get("maxItems") {
        Some(Number(maximum, ..)) =>
          if items.length().to_double() > maximum {
            issues.push(SchemaIssue::{
              path,
              code: "limit_exceeded",
              message: "array exceeds maxItems \{maximum.to_int()}",
            })
          }
        _ => ()
      }
      match obj.get("items") {
        Some(item_schema) =>
          for i, item in items {
            validate_into(item_schema, item, array_child(path, i), issues)
          }
        None => ()
      }
    }
    Object(map) => {
      let properties = match obj.get("properties") {
        Some(Object(props)) => props
        _ => Map([])
      }
      // required first (deterministic: schema order)
      match obj.get("required") {
        Some(Array(required_names)) =>
          for name_json in required_names {
            match name_json {
              String(name) =>
                if !map.contains(name) {
                  issues.push(SchemaIssue::{
                    path: object_child(path, name),
                    code: "missing_field",
                    message: "missing required field '\{name}'",
                  })
                }
              _ => ()
            }
          }
        _ => ()
      }
      // properties in schema order
      for name, child_schema in properties {
        match map.get(name) {
          Some(child) =>
            validate_into(child_schema, child, object_child(path, name), issues)
          None => ()
        }
      }
      // extras: false rejects unknown fields; an object schema validates them
      match obj.get("additionalProperties") {
        Some(False) =>
          for name, _ in map {
            if !properties.contains(name) {
              issues.push(SchemaIssue::{
                path: object_child(path, name),
                code: "unknown_field",
                message: "unknown field '\{name}' (additionalProperties is false)",
              })
            }
          }
        Some(extra_schema) =>
          match extra_schema {
            Object(_) =>
              for name, child in map {
                if !properties.contains(name) {
                  validate_into(
                    extra_schema,
                    child,
                    object_child(path, name),
                    issues,
                  )
                }
              }
            _ => ()
          }
        None => ()
      }
    }
    _ => ()
  }
}

///|
fn json_type_name(value : Json) -> String {
  match value {
    Null => "null"
    True | False => "boolean"
    Number(_, ..) => "number"
    String(_) => "string"
    Array(_) => "array"
    Object(_) => "object"
  }
}

///|
/// Render issues as a stable error object for the tool error envelope.
pub fn issues_to_json(issues : Array[SchemaIssue]) -> Json {
  let items : Array[Json] = []
  for issue in issues {
    let item : Map[String, Json] = {}
    item["path"] = Json::string(issue.path)
    item["code"] = Json::string(issue.code)
    item["message"] = Json::string(issue.message)
    items.push(Json::object(item))
  }
  if items.length() == 1 {
    items[0]
  } else {
    let obj : Map[String, Json] = {}
    obj["issues"] = Json::array(items)
    Json::object(obj)
  }
}
