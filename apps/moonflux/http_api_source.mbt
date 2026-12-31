// SPDX-License-Identifier: Apache-2.0
// Native JSON HTTP API source for heterogeneous REST integrations.
//
// This is deliberately a separate source type from `http`: the legacy source
// keeps its line-oriented GET/interval/cursor contract byte for byte, while
// `http_api` owns token acquisition, POST templates, JSON item extraction and
// page traversal. The source never reads a clock for business semantics: the
// host clock is used only for token expiry and request pacing.

///|
fn http_api_json_parse(text : String, label : String) -> Result[Json, String] {
  match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(doc) => Ok(doc)
    Err(_) => Err("\{label} is not valid JSON")
  }
}

///|
/// A dot-separated JSON field path. Empty means the document itself.
fn http_api_json_get(doc : Json, path : String) -> Json? {
  let mut cur = doc
  let mut rest = path
  while rest.length() > 0 {
    let (name, tail) = match rest.split_once(".") {
      Some((name, tail)) => (name.to_owned(), tail.to_owned())
      None => (rest, "")
    }
    let next = match cur {
      Object(obj) =>
        match obj.get(name) {
          Some(value) => value
          None => return None
        }
      _ => return None
    }
    cur = next
    rest = tail
  }
  Some(cur)
}

///|
/// Replaces the exact placeholder literals independently, so placeholders
/// nested inside a JSON request body do not fight with the JSON braces.
fn http_api_replace_literal(
  text : String,
  needle : String,
  replacement : String,
) -> String {
  if needle.length() == 0 {
    return text
  }
  let out = StringBuilder::new()
  let mut rest = text
  while true {
    match rest.find(needle) {
      None => {
        out.write_string(rest)
        break
      }
      Some(at) => {
        out.write_string(rest[0:at].to_owned())
        out.write_string(replacement)
        rest = rest[at + needle.length():rest.length()].to_owned()
      }
    }
  }
  out.to_string()
}

///|
/// Replaces only the exact http_api placeholders; every other brace is
/// literal. That matters for JSON request bodies, whose `{`/`}` must survive.
fn http_api_subst(
  text : String,
  page : Int64,
  offset : Int64,
  size : Int64,
  cursor : String,
) -> String {
  let mut out = text
  out = http_api_replace_literal(out, "{page}", page.to_string())
  out = http_api_replace_literal(out, "{offset}", offset.to_string())
  out = http_api_replace_literal(out, "{size}", size.to_string())
  http_api_replace_literal(out, "{cursor}", cursor)
}

///|
fn http_api_has_header(
  headers : Array[(String, String)],
  name : String,
) -> Bool {
  let want = name.to_lower()
  for pair in headers {
    if pair.0.to_lower() == want {
      return true
    }
  }
  false
}

///|
fn http_api_with_header(
  headers : Array[(String, String)],
  name : String,
  value : String,
) -> Array[(String, String)] {
  let out : Array[(String, String)] = []
  let want = name.to_lower()
  for pair in headers {
    if pair.0.to_lower() != want {
      out.push(pair)
    }
  }
  out.push((name, value))
  out
}

///|
fn http_api_with_default_content_type(
  headers : Array[(String, String)],
  content_type : String,
) -> Array[(String, String)] {
  if http_api_has_header(headers, "content-type") {
    return headers
  }
  let out = headers.copy()
  out.push(("Content-Type", content_type))
  out
}

///|
fn http_api_expand_headers(
  headers : Array[(String, String)],
  label : String,
) -> Result[Array[(String, String)], String] {
  let out : Array[(String, String)] = []
  for pair in headers {
    let (name, value) = pair
    let expanded = match expand_env(value, "\{label} header \{name}") {
      Ok(value) => value
      Err(e) => return Err(e)
    }
    out.push((name, expanded))
  }
  Ok(out)
}

///|
fn http_api_call(
  method : String,
  url : String,
  body : String,
  headers : Array[(String, String)],
  ca : String,
) -> Result[Bytes, String] {
  if method == "GET" {
    @connectors.http_get(url, headers, ca)
  } else {
    @connectors.http_post(url, @utf8.encode(body), headers, ca)
  }
}

///|
priv struct HttpApiTokenState {
  mut token : String
  mut expires_at_ms : Int64
  mut has_expiry : Bool
}

///|
fn HttpApiTokenState::empty() -> HttpApiTokenState {
  HttpApiTokenState::{ token: "", expires_at_ms: 0L, has_expiry: false, }
}

///|
fn http_api_acquire_token(
  auth : @spec.HttpApiAuthSpec,
  ca : String,
  state : HttpApiTokenState,
  now : Int64,
) -> Result[String, String] {
  let headers = match http_api_expand_headers(auth.headers, "http_api auth") {
    Ok(headers) => headers
    Err(e) => return Err(e)
  }
  let body = match expand_env(auth.body, "http_api auth body") {
    Ok(body) => body
    Err(e) => return Err(e)
  }
  let headers = if auth.method == "POST" && body.length() > 0 {
    http_api_with_default_content_type(
      headers, "application/x-www-form-urlencoded",
    )
  } else {
    headers
  }
  let response = match
    http_api_call(auth.method, auth.token_url, body, headers, ca) {
    Ok(body) => body
    Err(e) => return Err("token request: \{e}")
  }
  let text = @utf8.decode_lossy(response[0:response.length()])
  let doc = match http_api_json_parse(text, "token response") {
    Ok(doc) => doc
    Err(e) => return Err(e)
  }
  let token = match http_api_json_get(doc, auth.token_field) {
    Some(String(token)) if token.length() > 0 => token
    _ =>
      return Err(
        "token response has no non-empty string at \"\{auth.token_field}\"",
      )
  }
  let mut expires_at = 0L
  let mut has_expiry = false
  if auth.expires_in_field.length() > 0 {
    match http_api_json_get(doc, auth.expires_in_field) {
      Some(Number(n)) =>
        if n < 0.0 {
          return Err(
            "token response field \"\{auth.expires_in_field}\" is negative",
          )
        } else {
          has_expiry = true
          expires_at = now + (n * 1000.0).to_int64() - auth.refresh_before_ms
        }
      Some(String(s)) =>
        match (Ok(@string.parse_int(s[0:s.length()])) catch { e => Err(e) }) {
          Ok(seconds) if seconds >= 0 => {
            has_expiry = true
            expires_at = now +
              seconds.to_int64() * 1000L -
              auth.refresh_before_ms
          }
          _ =>
            return Err(
              "token response field \"\{auth.expires_in_field}\" is not a non-negative number",
            )
        }
      Some(_) =>
        return Err(
          "token response field \"\{auth.expires_in_field}\" is neither a number nor a numeric string",
        )
      None => ()
    }
  }
  state.token = token
  state.expires_at_ms = expires_at
  state.has_expiry = has_expiry
  Ok(token)
}

///|
fn http_api_token(
  auth : @spec.HttpApiAuthSpec?,
  ca : String,
  state : HttpApiTokenState,
  now : Int64,
) -> Result[String, String] {
  match auth {
    None => Ok("")
    Some(auth) =>
      if state.token.length() > 0 &&
        (!state.has_expiry || now < state.expires_at_ms) {
        Ok(state.token)
      } else {
        state.token = ""
        state.has_expiry = false
        http_api_acquire_token(auth, ca, state, now)
      }
  }
}

///|
priv struct HttpApiState {
  token : HttpApiTokenState
  mut page : Int64
  mut offset : Int64
  mut cursor : String
  mut pages_fetched : Int64
  mut done : Bool
  mut last_poll_ms : Int64
  mut last_request_ms : Int64
}

///|
fn http_api_initial_state(spec : @spec.HttpApiSpec) -> HttpApiState {
  HttpApiState::{
    token: HttpApiTokenState::empty(),
    page: spec.pagination.start,
    offset: spec.pagination.start,
    cursor: spec.pagination.initial_cursor,
    pages_fetched: 0L,
    done: false,
    last_poll_ms: 0L,
    last_request_ms: 0L,
  }
}

///|
fn http_api_reset_cycle(spec : @spec.HttpApiSpec, state : HttpApiState) -> Unit {
  state.page = spec.pagination.start
  state.offset = spec.pagination.start
  state.cursor = spec.pagination.initial_cursor
  state.pages_fetched = 0L
  state.done = false
}

///|
fn http_api_request_headers(
  spec : @spec.HttpApiSpec,
  token : String,
  page : Int64,
  offset : Int64,
  size : Int64,
  cursor : String,
) -> Array[(String, String)] {
  let out : Array[(String, String)] = []
  for pair in spec.headers {
    let (name, value) = pair
    out.push((name, http_api_subst(value, page, offset, size, cursor)))
  }
  match spec.auth {
    Some(auth) => http_api_with_header(out, auth.header, auth.prefix + token)
    None => out
  }
}

///|
fn http_api_do_request(
  spec : @spec.HttpApiSpec,
  state : HttpApiState,
  now : Int64,
) -> Result[Bytes, String] {
  let size = spec.pagination.size
  let url = http_api_subst(
    spec.url,
    state.page,
    state.offset,
    size,
    state.cursor,
  )
  let body = if spec.method == "POST" {
    http_api_subst(spec.body, state.page, state.offset, size, state.cursor)
  } else {
    ""
  }
  let mut attempt = 0
  while true {
    let token = match http_api_token(spec.auth, spec.ca, state.token, now) {
      Ok(token) => token
      Err(e) => return Err(e)
    }
    let mut headers = http_api_request_headers(
      spec,
      token,
      state.page,
      state.offset,
      size,
      state.cursor,
    )
    if spec.method == "POST" && body.length() > 0 {
      headers = http_api_with_default_content_type(headers, "application/json")
    }
    state.last_request_ms = now
    match http_api_call(spec.method, url, body, headers, spec.ca) {
      Ok(response) => return Ok(response)
      Err(e) =>
        if attempt == 0 && spec.auth is Some(_) && e.contains("HTTP status 401") {
          state.token.token = ""
          state.token.has_expiry = false
          attempt = 1
        } else {
          return Err(e)
        }
    }
  } nobreak {
    Err("unreachable: http_api request loop returns on success or error")
  }
}

///|
fn http_api_item_key(item : Json, key_path : String) -> Result[Bytes, String] {
  if key_path.length() == 0 {
    return Ok(b"")
  }
  match http_api_json_get(item, key_path) {
    Some(String(key)) => Ok(@utf8.encode(key))
    Some(value) => Ok(@utf8.encode(value.stringify()))
    None => Err("response item has no key at \"\{key_path}\"")
  }
}

///|
/// Coerces one mapped numeric field. Tencent-style APIs return numbers as
/// JSON strings ("3.970"); explicit `array_number_fields` turns exactly
/// those strings into JSON numbers without guessing about other fields.
fn http_api_number_value(value : Json) -> Result[Json, String] {
  match value {
    Number(n, ..) => Ok(Json::number(n))
    String(text) => {
      let text = text.trim().to_owned()
      match (Ok(@json.parse(text)) catch { e => Err(e) }) {
        Ok(Number(n, ..)) => Ok(Json::number(n))
        _ => Err("expected a number or numeric string, got \"\{text}\"")
      }
    }
    _ => Err("expected a number or numeric string")
  }
}

///|
/// Maps a positional JSON array item to a JSON object with the configured
/// field names. The length must match exactly: silently dropping extra
/// columns would lose data, and filling missing ones would invent it.
fn http_api_shape_array_item(
  item : Json,
  fields : Array[String],
  number_fields : Array[String],
  index : Int32,
) -> Result[Json, String] {
  match item {
    Array(values) => {
      if values.length() != fields.length() {
        return Err(
          "response item \{index} has \{values.length()} elements but response.array_fields declares \{fields.length()}",
        )
      }
      let shaped : Map[String, Json] = {}
      for j, field in fields {
        let raw = values[j]
        let value = if number_fields.contains(field) {
          match http_api_number_value(raw) {
            Ok(value) => value
            Err(e) =>
              return Err("response item \{index} field \"\{field}\": \{e}")
          }
        } else {
          raw
        }
        shaped[field] = value
      }
      Ok(Json::object(shaped))
    }
    _ =>
      Err(
        "response item \{index} is not an array; response.array_fields maps array items to objects",
      )
  }
}

///|
fn http_api_records_from_json(
  spec : @spec.HttpApiSpec,
  doc : Json,
  now : Int64,
) -> Result[(Array[@protocol.Record], Int64), String] {
  let value = if spec.response.items_path.length() == 0 {
    Some(doc)
  } else {
    http_api_json_get(doc, spec.response.items_path)
  }
  let items = match value {
    Some(Array(items)) => items
    Some(_) =>
      return Err(
        "response field \"\{spec.response.items_path}\" is not an array",
      )
    None =>
      return Err("response has no array at \"\{spec.response.items_path}\"")
  }
  let records : Array[@protocol.Record] = []
  for i, item in items {
    let shaped = if spec.response.array_fields.length() > 0 {
      match
        http_api_shape_array_item(
          item,
          spec.response.array_fields,
          spec.response.array_number_fields,
          i,
        ) {
        Ok(shaped) => shaped
        Err(e) => return Err(e)
      }
    } else {
      item
    }
    let key = match http_api_item_key(shaped, spec.response.key_path) {
      Ok(key) => key
      Err(e) => return Err(e)
    }
    let value = match shaped {
      String(s) => @utf8.encode(s)
      _ => @utf8.encode(shaped.stringify())
    }
    records.push(@protocol.Record::{ timestamp: now, key, value, headers: [], })
  }
  Ok((records, items.length().to_int64()))
}

///|
fn http_api_next_cursor(doc : Json, next_path : String) -> String {
  match http_api_json_get(doc, next_path) {
    Some(String(next)) => next
    _ => ""
  }
}

///|
fn http_api_pull(
  spec : @spec.HttpApiSpec,
  state : HttpApiState,
) -> Result[@connectors.SourcePull, String] {
  let now = @env.now().reinterpret_as_int64()
  if state.done {
    if spec.interval_ms <= 0L {
      return Ok(@connectors.Exhausted)
    }
    if now - state.last_poll_ms < spec.interval_ms {
      return Ok(@connectors.Quiet)
    }
    http_api_reset_cycle(spec, state)
  }
  if spec.min_request_interval_ms > 0L &&
    state.last_request_ms > 0L &&
    now - state.last_request_ms < spec.min_request_interval_ms {
    return Ok(@connectors.Quiet)
  }
  let response = match http_api_do_request(spec, state, now) {
    Ok(response) => response
    Err(e) => return Err(e)
  }
  let text = @utf8.decode_lossy(response[0:response.length()])
  let mut records : Array[@protocol.Record] = []
  let mut item_count = 0L
  let mut doc : Json? = None
  if spec.response.format == "lines" {
    records = @connectors.records_from_text(text, now)
    item_count = records.length().to_int64()
  } else {
    let parsed = match http_api_json_parse(text, "response") {
      Ok(doc) => doc
      Err(e) => return Err(e)
    }
    doc = Some(parsed)
    let (parsed_records, count) = match
      http_api_records_from_json(spec, parsed, now) {
      Ok(parts) => parts
      Err(e) => return Err(e)
    }
    records = parsed_records
    item_count = count
  }
  state.pages_fetched = state.pages_fetched + 1L
  let pagination = spec.pagination
  let mut done = item_count == 0L || pagination.mode == "none"
  if pagination.mode == "page" || pagination.mode == "offset" {
    if pagination.size > 0L && item_count < pagination.size {
      done = true
    }
  }
  let mut next_cursor = ""
  if pagination.mode == "cursor" {
    let parsed = match doc {
      Some(doc) => doc
      None => return Err("cursor pagination requires a JSON response")
    }
    next_cursor = http_api_next_cursor(parsed, pagination.next_path)
    if next_cursor.length() == 0 {
      done = true
    }
  }
  if !done && state.pages_fetched >= pagination.max_pages {
    warn(
      "http_api: pagination reached max_pages=\{pagination.max_pages} at \{spec.url}; stopping (raise pagination.max_pages to read more)\n",
    )
    done = true
  }
  if done {
    state.done = true
    state.last_poll_ms = now
  } else if pagination.mode == "page" {
    state.page = state.page + 1L
  } else if pagination.mode == "offset" {
    state.offset = state.offset + pagination.size
  } else if pagination.mode == "cursor" {
    state.cursor = next_cursor
  }
  if records.length() > 0 {
    Ok(@connectors.Records(records))
  } else if spec.interval_ms > 0L {
    Ok(@connectors.Quiet)
  } else {
    Ok(@connectors.Exhausted)
  }
}

///|
/// Build the HTTP API source. The token cache is process-local and persists
/// across pulls within one run; `retryable` is true only for polling sources,
/// so a one-shot 4xx fails the job while a poller retries with liveness.
fn http_api_source(spec : @spec.HttpApiSpec) -> @connectors.Source {
  let state = http_api_initial_state(spec)
  @connectors.Source::{
    name: "http_api:\{spec.method} \{spec.url}",
    retryable: spec.interval_ms > 0L,
    pull: fn() { http_api_pull(spec, state) },
  }
}
