// SPDX-License-Identifier: Apache-2.0
// MCP tools: the typed description clients see and the canonical result
// envelope moonflux returns.
//
// Content contract (pinned by tests and the MCP gate): a tool result is
// `content: [{type:"text", text: <canonical JSON>}]` plus the same value as
// `structuredContent`, with `isError` on failures. The canonical JSON is
// either {"ok":true,"data":...} or {"ok":false,"error":{...}}; there is one
// truth, serialized once, so a model reading text and a client reading
// structuredContent cannot disagree.

///|
pub const MAX_TOOL_NAME_CHARS : Int32 = 128

///|
/// One tool definition. `input_schema` is a JSON Schema object in the subset
/// core/mcp validates; `annotations` are the standard MCP hints.
#derive(Debug, Eq)
pub(all) struct ToolSpec {
  name : String
  title : String?
  description : String
  input_schema : Json
  output_schema : Json?
  read_only : Bool
  destructive : Bool
  idempotent : Bool
  open_world : Bool
}

///|
/// A read-only tool: no side effects, safe to retry, closed world.
pub fn read_only_tool(
  name : String,
  title : String?,
  description : String,
  input_schema : Json,
) -> ToolSpec {
  ToolSpec::{
    name,
    title,
    description,
    input_schema,
    output_schema: None,
    read_only: true,
    destructive: false,
    idempotent: true,
    open_world: false,
  }
}

///|
/// A write tool. Moonflux writes are additive upserts (no delete tool exists
/// in this slice), so destructiveHint is false and idempotentHint is false:
/// an apply carries a plan_id that becomes stale after it succeeds, so a
/// blind retry is refused rather than silently re-applied.
pub fn write_tool(
  name : String,
  title : String?,
  description : String,
  input_schema : Json,
) -> ToolSpec {
  ToolSpec::{
    name,
    title,
    description,
    input_schema,
    output_schema: None,
    read_only: false,
    destructive: false,
    idempotent: false,
    open_world: false,
  }
}

///|
pub fn ToolSpec::to_json(self : ToolSpec) -> Json {
  let annotations : Map[String, Json] = {}
  annotations["readOnlyHint"] = Json::boolean(self.read_only)
  annotations["destructiveHint"] = Json::boolean(self.destructive)
  annotations["idempotentHint"] = Json::boolean(self.idempotent)
  annotations["openWorldHint"] = Json::boolean(self.open_world)
  let map : Map[String, Json] = {}
  map["name"] = Json::string(self.name)
  match self.title {
    Some(title) => if title.length() > 0 { map["title"] = Json::string(title) }
    None => ()
  }
  map["description"] = Json::string(self.description)
  map["inputSchema"] = self.input_schema
  match self.output_schema {
    Some(schema) => map["outputSchema"] = schema
    None => ()
  }
  map["annotations"] = Json::object(annotations)
  Json::object(map)
}

///|
/// Validate one tool definition against the protocol constraints this server
/// promises itself: a name clients can use, a non-empty description, an
/// object input schema that rejects unknown fields, and coherent annotations.
pub fn validate_tool_spec(tool : ToolSpec) -> Array[String] {
  let problems : Array[String] = []
  let name = tool.name
  if name.length() < 1 || name.length() > MAX_TOOL_NAME_CHARS {
    problems.push(
      "tool name must be 1..\{MAX_TOOL_NAME_CHARS} characters (got \{name.length()})",
    )
  }
  for i in 0..<name.length() {
    let c = name.unsafe_charcode_at(i)
    let ok = (c >= 'a' && c <= 'z') ||
      (c >= 'A' && c <= 'Z') ||
      (c >= '0' && c <= '9') ||
      c == '_' ||
      c == '-' ||
      c == '.'
    if !ok {
      problems.push(
        "tool name '\{name}' contains a character outside [A-Za-z0-9_.-]",
      )
      break
    }
  }
  if tool.description.length() == 0 {
    problems.push("tool '\{name}' has an empty description")
  }
  if tool.description.length() > 4096 {
    problems.push(
      "tool '\{name}' description exceeds 4096 characters (models select tools from it; keep it focused)",
    )
  }
  match tool.input_schema {
    Object(schema) => {
      match schema.get("type") {
        Some(String("object")) => ()
        _ =>
          problems.push("tool '\{name}' inputSchema must have type \"object\"")
      }
      match schema.get("additionalProperties") {
        Some(False) => ()
        _ =>
          problems.push(
            "tool '\{name}' inputSchema must set additionalProperties:false",
          )
      }
    }
    _ => problems.push("tool '\{name}' inputSchema must be a JSON object")
  }
  match tool.output_schema {
    Some(Object(_)) => ()
    Some(_) =>
      problems.push(
        "tool '\{name}' outputSchema must be an object when present",
      )
    None => ()
  }
  if tool.read_only && tool.destructive {
    problems.push(
      "tool '\{name}' cannot be both readOnlyHint and destructiveHint",
    )
  }
  problems
}

///|
/// The canonical success envelope.
pub fn ok_envelope(
  data : Json,
  warnings : Array[String],
  truncated : Bool,
) -> Json {
  let warning_json : Array[Json] = []
  for warning in warnings {
    warning_json.push(Json::string(warning))
  }
  let map : Map[String, Json] = {}
  map["ok"] = Json::boolean(true)
  map["data"] = data
  map["warnings"] = Json::array(warning_json)
  map["truncated"] = Json::boolean(truncated)
  Json::object(map)
}

///|
/// The canonical error envelope. `path` names the offending parameter when
/// there is one; `details` carries structured issues without a second error
/// vocabulary.
pub fn error_envelope(
  code : String,
  message : String,
  path : String?,
  details : Json?,
) -> Json {
  let error : Map[String, Json] = {}
  error["code"] = Json::string(code)
  error["message"] = Json::string(message)
  match path {
    Some(path) => error["path"] = Json::string(path)
    None => ()
  }
  match details {
    Some(details) => error["details"] = details
    None => ()
  }
  let map : Map[String, Json] = {}
  map["ok"] = Json::boolean(false)
  map["error"] = Json::object(error)
  Json::object(map)
}

///|
fn tool_result(envelope : Json, is_error : Bool) -> Json {
  let text : Map[String, Json] = {}
  text["type"] = Json::string("text")
  text["text"] = Json::string(canonical_json(envelope))
  let content : Array[Json] = [Json::object(text)]
  let map : Map[String, Json] = {}
  map["content"] = Json::array(content)
  map["structuredContent"] = envelope
  map["isError"] = Json::boolean(is_error)
  Json::object(map)
}

///|
/// A successful tool result carrying `data`.
pub fn ok_tool_result(
  data : Json,
  warnings : Array[String],
  truncated : Bool,
) -> Json {
  tool_result(ok_envelope(data, warnings, truncated), false)
}

///|
/// A tool execution error (result.isError = true, not a JSON-RPC error).
pub fn error_tool_result(
  code : String,
  message : String,
  path : String?,
  details : Json?,
) -> Json {
  tool_result(error_envelope(code, message, path, details), true)
}

///|
/// Schema violations become one tool execution error. The first issue (sorted
/// deterministically) sets code/message/path; all issues are in `details`.
pub fn schema_error_tool_result(issues : Array[SchemaIssue]) -> Json {
  if issues.length() == 0 {
    return error_tool_result("bad_value", "invalid arguments", None, None)
  }
  let first = issues[0]
  error_tool_result(
    first.code,
    first.message,
    Some(first.path),
    Some(issues_to_json(issues)),
  )
}
