// SPDX-License-Identifier: Apache-2.0
// MCP 2026-07-28 protocol facts: supported versions, the per-request `_meta`
// envelope, version negotiation errors, server capabilities and the result
// shape (resultType + serverInfo).
//
// The 2026-07-28 revision is stateless: there is no initialize handshake and
// no Mcp-Session-Id. Every request carries its protocol version and client
// capabilities in params._meta. Earlier handshake versions are served as a
// compatibility path (initialize / notifications/initialized), chosen by the
// host from how the client opens.

///|
pub const LATEST_PROTOCOL_VERSION : String = "2026-07-28"

///|
pub const LATEST_LEGACY_VERSION : String = "2025-11-25"

///|
pub const META_PROTOCOL_VERSION : String = "io.modelcontextprotocol/protocolVersion"

///|
pub const META_CLIENT_INFO : String = "io.modelcontextprotocol/clientInfo"

///|
pub const META_CLIENT_CAPABILITIES : String = "io.modelcontextprotocol/clientCapabilities"

///|
pub const META_SERVER_INFO : String = "io.modelcontextprotocol/serverInfo"

///|
/// Modern protocol revisions: per-request `_meta`, no initialize handshake.
pub fn modern_protocol_versions() -> Array[String] {
  ["2026-07-28"]
}

///|
/// Legacy handshake revisions this server answers on both transports. The
/// 2024-11-05 HTTP+SSE transport is not implemented; a client requesting that
/// version is counter-offered the newest legacy version.
pub fn legacy_protocol_versions() -> Array[String] {
  ["2025-11-25", "2025-06-18", "2025-03-26"]
}

///|
/// Every protocol version this server can speak, newest first.
pub fn supported_protocol_versions() -> Array[String] {
  let out : Array[String] = []
  for version in modern_protocol_versions() {
    out.push(version)
  }
  for version in legacy_protocol_versions() {
    out.push(version)
  }
  out
}

///|
pub fn is_modern_protocol_version(version : String) -> Bool {
  for candidate in modern_protocol_versions() {
    if candidate == version {
      return true
    }
  }
  false
}

///|
pub fn is_legacy_protocol_version(version : String) -> Bool {
  for candidate in legacy_protocol_versions() {
    if candidate == version {
      return true
    }
  }
  false
}

///|
/// The modern request envelope carried in params._meta.
#derive(Debug, Eq)
pub(all) struct RequestMeta {
  protocol_version : String
  client_info : Json?
  client_capabilities : Json
}

///|
/// Validate the required modern per-request metadata. Missing or mis-typed
/// fields are Invalid Params (-32602), as the 2026-07-28 spec requires.
pub fn parse_request_meta(params : Json) -> Result[RequestMeta, RpcError] {
  let params_obj = match params {
    Object(obj) => obj
    _ =>
      return Err(
        RpcError::new(
          INVALID_PARAMS,
          "params._meta must be an object carrying the required protocolVersion and clientCapabilities keys",
        ),
      )
  }
  let meta = match params_obj.get("_meta") {
    Some(Object(meta)) => meta
    _ =>
      return Err(
        RpcError::new(
          INVALID_PARAMS,
          "params._meta must be an object carrying the required protocolVersion and clientCapabilities keys",
        ),
      )
  }
  let missing : Array[String] = []
  if !meta.contains(META_PROTOCOL_VERSION) {
    missing.push(META_PROTOCOL_VERSION)
  }
  if !meta.contains(META_CLIENT_CAPABILITIES) {
    missing.push(META_CLIENT_CAPABILITIES)
  }
  if missing.length() > 0 {
    return Err(
      RpcError::new(
        INVALID_PARAMS,
        "params._meta is missing the required envelope key(s): \{missing.join(", ")}",
      ),
    )
  }
  let version = match meta.get(META_PROTOCOL_VERSION) {
    Some(String(version)) => version
    _ =>
      return Err(
        RpcError::new(
          INVALID_PARAMS,
          "\{META_PROTOCOL_VERSION} must be a string",
        ),
      )
  }
  let capabilities = match meta.get(META_CLIENT_CAPABILITIES) {
    Some(Object(capabilities)) => Json::object(capabilities)
    _ =>
      return Err(
        RpcError::new(
          INVALID_PARAMS,
          "\{META_CLIENT_CAPABILITIES} must be an object",
        ),
      )
  }
  let client_info = match meta.get(META_CLIENT_INFO) {
    None => None
    Some(Object(info)) => Some(Json::object(info))
    Some(_) =>
      return Err(
        RpcError::new(
          INVALID_PARAMS,
          "\{META_CLIENT_INFO} must be an object when present",
        ),
      )
  }
  Ok(RequestMeta::{
    protocol_version: version,
    client_info,
    client_capabilities: capabilities,
  })
}

///|
/// Accept a modern protocol version or return the spec-mandated
/// UnsupportedProtocolVersionError (-32022) listing the supported set.
pub fn check_modern_version(version : String) -> Result[Unit, RpcError] {
  if is_modern_protocol_version(version) {
    return Ok(())
  }
  let supported : Array[Json] = []
  for candidate in modern_protocol_versions() {
    supported.push(Json::string(candidate))
  }
  let data : Map[String, Json] = {}
  data["supported"] = Json::array(supported)
  data["requested"] = Json::string(version)
  Err(
    RpcError::with_data(
      UNSUPPORTED_PROTOCOL_VERSION,
      "Unsupported protocol version",
      Json::object(data),
    ),
  )
}

///|
/// Legacy version negotiation: the requested version if supported, otherwise
/// the latest legacy version (the client decides whether it can continue).
pub fn negotiate_legacy_version(requested : String) -> String {
  if is_legacy_protocol_version(requested) {
    requested
  } else {
    LATEST_LEGACY_VERSION
  }
}

///|
/// Implementation object (`name` + `version`). Optional title is included
/// when non-empty.
pub fn implementation_json(
  name : String,
  title : String,
  version : String,
) -> Json {
  let map : Map[String, Json] = {}
  map["name"] = Json::string(name)
  map["version"] = Json::string(version)
  if title.length() > 0 {
    map["title"] = Json::string(title)
  }
  Json::object(map)
}

///|
/// The moonflux server identity stamped into every result's `_meta`.
pub fn server_info_json(version : String) -> Json {
  implementation_json("moonflux", "moonflux", version)
}

///|
/// Capabilities advertised by this server. `listChanged` and `subscribe` are
/// false: the tool/resource/prompt sets are fixed at process start and there
/// is no subscriptions/listen stream.
pub fn server_capabilities_json() -> Json {
  let tools : Map[String, Json] = {}
  tools["listChanged"] = Json::boolean(false)
  let resources : Map[String, Json] = {}
  resources["listChanged"] = Json::boolean(false)
  resources["subscribe"] = Json::boolean(false)
  let prompts : Map[String, Json] = {}
  prompts["listChanged"] = Json::boolean(false)
  let caps : Map[String, Json] = {}
  caps["tools"] = Json::object(tools)
  caps["resources"] = Json::object(resources)
  caps["prompts"] = Json::object(prompts)
  Json::object(caps)
}

///|
/// Add resultType (modern only) and `_meta.serverInfo` (modern only; the
/// legacy handshake clients never asked for it and some parse strictly).
/// Returns a result object with the fields added; other fields are preserved.
pub fn complete_result(
  result : Json,
  modern : Bool,
  server_info : Json,
) -> Json {
  if !modern {
    return result
  }
  match result {
    Object(map) => {
      if !map.contains("resultType") {
        map["resultType"] = Json::string("complete")
      }
      let meta = match map.get("_meta") {
        Some(Object(existing)) => {
          existing[META_SERVER_INFO] = server_info
          existing
        }
        _ => {
          let meta : Map[String, Json] = {}
          meta[META_SERVER_INFO] = server_info
          meta
        }
      }
      map["_meta"] = Json::object(meta)
      Json::object(map)
    }
    _ => result
  }
}

///|
/// Add the caching hints modern 2026-07-28 servers MUST include on cacheable
/// results (server/discover, the list methods, resources/read). `ttl_ms` is
/// clamped to >= 0; an unknown scope is treated as "private" (the safe one).
pub fn with_cache_hints(result : Json, ttl_ms : Int32, scope : String) -> Json {
  match result {
    Object(map) => {
      map["ttlMs"] = Json::number(
        (if ttl_ms < 0 { 0 } else { ttl_ms }).to_double(),
      )
      map["cacheScope"] = Json::string(
        if scope == "public" {
          "public"
        } else {
          "private"
        },
      )
      Json::object(map)
    }
    _ => result
  }
}

///|
/// HeaderMismatch (-32020): the HTTP mirrored headers disagree with the body
/// (or a required routing header is missing/malformed). HTTP status 400.
pub fn header_mismatch_error(message : String) -> RpcError {
  RpcError::new(HEADER_MISMATCH, message)
}

///|
/// MissingRequiredClientCapability (-32021) with data.requiredCapabilities.
pub fn missing_client_capability_error(
  required : Json,
  message : String,
) -> RpcError {
  let data : Map[String, Json] = {}
  data["requiredCapabilities"] = required
  RpcError::with_data(
    MISSING_REQUIRED_CLIENT_CAPABILITY,
    message,
    Json::object(data),
  )
}

///|
/// The 2026-07-28 server/discover result (before host-specific fields like
/// `instructions`). Cacheable, so cache hints are attached.
pub fn discover_result(
  server_info : Json,
  ttl_ms : Int32,
  instructions : String?,
) -> Json {
  let supported : Array[Json] = []
  for version in supported_protocol_versions() {
    supported.push(Json::string(version))
  }
  let map : Map[String, Json] = {}
  map["resultType"] = Json::string("complete")
  map["supportedVersions"] = Json::array(supported)
  map["capabilities"] = server_capabilities_json()
  let meta : Map[String, Json] = {}
  meta[META_SERVER_INFO] = server_info
  map["_meta"] = Json::object(meta)
  match instructions {
    Some(text) =>
      if text.length() > 0 {
        map["instructions"] = Json::string(text)
      }
    None => ()
  }
  with_cache_hints(Json::object(map), ttl_ms, "public")
}
