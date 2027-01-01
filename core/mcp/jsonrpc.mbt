// SPDX-License-Identifier: Apache-2.0
// JSON-RPC 2.0 over MCP: message shapes, the standard error codes and the
// MCP-reserved codes. Parsing is strict about the envelope: `jsonrpc` must be
// "2.0", `method` must be a string, `id` must be a string or number (never
// null), and `params` must be an object when present. Batch arrays are not
// MCP messages and are refused as Invalid Request.

///|
pub const PARSE_ERROR : Int32 = -32700

///|
pub const INVALID_REQUEST : Int32 = -32600

///|
pub const METHOD_NOT_FOUND : Int32 = -32601

///|
pub const INVALID_PARAMS : Int32 = -32602

///|
pub const INTERNAL_ERROR : Int32 = -32603

///|
/// Application-defined codes used by the moonflux host. They sit outside
/// JSON-RPC's reserved -32768..-32000 range, as the 2026-07-28 spec asks for
/// purposes the protocol does not define.
pub const FORBIDDEN : Int32 = -28000

///|
pub const RATE_LIMITED : Int32 = -28001

///|
pub const UNAUTHORIZED : Int32 = -28002

///|
/// MCP 2026-07-28 reserved codes. The 2026 revision moved new protocol codes
/// into -32020..-32099; the legacy -32002 (resource not found) is no longer
/// emitted.
pub const HEADER_MISMATCH : Int32 = -32020

///|
pub const MISSING_REQUIRED_CLIENT_CAPABILITY : Int32 = -32021

///|
pub const UNSUPPORTED_PROTOCOL_VERSION : Int32 = -32022

///|
/// A JSON-RPC error object. `data` is present only when the protocol assigns
/// a shape to it (UnsupportedProtocolVersionError, HeaderMismatch, ...).
#derive(Debug, Eq)
pub(all) struct RpcError {
  code : Int32
  message : String
  data : Json?
}

///|
pub fn RpcError::new(code : Int32, message : String) -> RpcError {
  RpcError::{ code, message, data: None, }
}

///|
pub fn RpcError::with_data(
  code : Int32,
  message : String,
  data : Json,
) -> RpcError {
  RpcError::{ code, message, data: Some(data), }
}

///|
pub fn RpcError::to_json(self : RpcError) -> Json {
  let map : Map[String, Json] = {}
  map["code"] = Json::number(self.code.to_double())
  map["message"] = Json::string(self.message)
  match self.data {
    Some(data) => map["data"] = data
    None => ()
  }
  Json::object(map)
}

///|
/// A parsed request: an envelope with an `id`.
#derive(Debug, Eq)
pub(all) struct RpcRequest {
  id : Json
  method : String
  params : Json
}

///|
/// A parsed notification: an envelope without an `id`.
#derive(Debug, Eq)
pub(all) struct RpcNotification {
  method : String
  params : Json
}

///|
#derive(Debug, Eq)
pub(all) enum Incoming {
  Request(RpcRequest)
  Notification(RpcNotification)
}

///|
/// Parse one JSON-RPC message from an already-decoded JSON value.
pub fn parse_incoming(value : Json) -> Result[Incoming, RpcError] {
  let obj = match value {
    Object(obj) => obj
    _ =>
      return Err(
        RpcError::new(
          INVALID_REQUEST,
          "JSON-RPC message must be a single request or notification object",
        ),
      )
  }
  match obj.get("jsonrpc") {
    Some(String(version)) if version == "2.0" => ()
    _ =>
      return Err(
        RpcError::new(INVALID_REQUEST, "jsonrpc must be exactly \"2.0\""),
      )
  }
  let method = match obj.get("method") {
    Some(String(method)) if method.length() > 0 => method
    _ =>
      return Err(
        RpcError::new(INVALID_REQUEST, "method must be a non-empty string"),
      )
  }
  let params = match obj.get("params") {
    None => Json::object(Map([]))
    Some(Object(p)) => Json::object(p)
    Some(_) =>
      return Err(
        RpcError::new(INVALID_PARAMS, "params must be an object when present"),
      )
  }
  match obj.get("id") {
    None => Ok(Incoming::Notification(RpcNotification::{ method, params, }))
    Some(id) =>
      match id {
        String(_) | Number(_, ..) =>
          Ok(Incoming::Request(RpcRequest::{ id, method, params, }))
        _ =>
          Err(
            RpcError::new(
              INVALID_REQUEST,
              "request id must be a string or number, not null",
            ),
          )
      }
  }
}

///|
/// Parse one line of JSON-RPC text. A syntax error is PARSE_ERROR.
pub fn parse_incoming_text(text : String) -> Result[Incoming, RpcError] {
  let value = @json.parse(text) catch {
    _ => return Err(RpcError::new(PARSE_ERROR, "Parse error"))
  }
  parse_incoming(value)
}

///|
/// A successful JSON-RPC response envelope.
pub fn encode_result(id : Json, result : Json) -> Json {
  let map : Map[String, Json] = {}
  map["jsonrpc"] = Json::string("2.0")
  map["id"] = id
  map["result"] = result
  Json::object(map)
}

///|
/// An error JSON-RPC response envelope. `id` is null when no id could be read.
pub fn encode_error(id : Json?, err : RpcError) -> Json {
  let map : Map[String, Json] = {}
  map["jsonrpc"] = Json::string("2.0")
  map["id"] = match id {
    Some(id) => id
    None => Json::null()
  }
  map["error"] = err.to_json()
  Json::object(map)
}

///|
/// A successful JSON-RPC response with a parse-time-known id.
pub fn encode_success(id : Json, result : Json) -> Json {
  encode_result(id, result)
}
