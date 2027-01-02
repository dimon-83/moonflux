// SPDX-License-Identifier: Apache-2.0
// core/spec: PipelineSpec v1alpha1 — the single source of truth for
// pipelines (golden rule 7). Pure parsing/validation, no IO; JSON is
// the on-the-wire/document form (a JSON document is also valid YAML,
// so YAML-authored specs using JSON syntax remain compatible).
//
// Validation collects ALL errors into a list so future editors can
// annotate every problem in one pass.

///|
/// The apiVersion this kernel understands.
pub const SPEC_API_VERSION = "moonflux.io/v1alpha1"

///|
/// The kind this kernel understands.
pub const SPEC_KIND = "Pipeline"

///|
/// One validation failure: JSON-path-style location, stable machine
/// code, human message.
#derive(Debug, Eq, Show)
pub(all) struct SpecError {
  path : String
  code : String
  message : String
}

///|

///|
/// Token acquisition for the native HTTP API source. The token endpoint is a
/// separate request; its headers/body may contain `${VAR}` references, which
/// are expanded from the node environment at request time (never persisted).
#derive(Debug, Eq, Show)
pub(all) struct HttpApiAuthSpec {
  token_url : String
  method : String
  headers : Array[(String, String)]
  body : String
  token_field : String
  expires_in_field : String
  header : String
  prefix : String
  refresh_before_ms : Int64
}

///|
/// How an `http_api` response becomes records. `json` is the default: items at
/// `items_path` (empty means the root array) each become one record. `lines`
/// keeps the old newline-oriented shape for compatibility/convenience.
/// `array_fields` optionally maps positional array items to named object
/// fields (the shape `mbel-record` needs); `array_number_fields` names the
/// subset of those fields whose string values are coerced to JSON numbers.
#derive(Debug, Eq, Show)
pub(all) struct HttpResponseSpec {
  format : String
  items_path : String
  key_path : String
  array_fields : Array[String]
  array_number_fields : Array[String]
}

///|
/// Declarative page/offset/cursor traversal for an `http_api` source.
#derive(Debug, Eq, Show)
pub(all) struct HttpPaginationSpec {
  mode : String
  start : Int64
  size : Int64
  next_path : String
  initial_cursor : String
  max_pages : Int64
}

///|
/// WebSocket source: a client that connects to ws:// or wss://, optionally
/// sends one initial text message (`send`), and turns each text/binary
/// message into a record. It is a data connector, independent of the
/// `serve --ws` browser MFS transport.
#derive(Debug, Eq, Show)
pub(all) struct WsSourceSpec {
  url : String
  headers : Array[(String, String)]
  ca : String
  send : String?
}

///|
/// WebSocket sink: a client that sends each record's value as one WebSocket
/// message. `frame` is "binary" (default, byte-preserving) or "text".
#derive(Debug, Eq, Show)
pub(all) struct WsSinkSpec {
  url : String
  headers : Array[(String, String)]
  ca : String
  frame : String
}

///|
/// The `http_api` source: a JSON API pull with optional token acquisition,

///|
/// The `http_api` source: a JSON API pull with optional token acquisition,
/// POST bodies, response item extraction and one-page-at-a-time pagination.
/// The request is a template over `{url}`-style placeholders `{page}`,
/// `{offset}`, `{cursor}` and `{size}` in url/headers/body.
#derive(Debug, Eq, Show)
pub(all) struct HttpApiSpec {
  url : String
  method : String
  headers : Array[(String, String)]
  body : String
  interval_ms : Int64
  ca : String
  auth : HttpApiAuthSpec?
  response : HttpResponseSpec
  pagination : HttpPaginationSpec
  min_request_interval_ms : Int64
}

///|
#derive(Debug, Eq, Show)
pub(all) enum SourceSpec {
  /// Read newline-delimited text from a local file path.
  FileSource(String)
  /// HTTP GET a URL; the response body splits into lines (P1).
  /// The `Int64` is the poll interval in milliseconds: 0 keeps the
  /// original one-shot behavior (one body, then `Exhausted`), a positive
  /// value makes it a polling source that re-fetches (P30/T109).
  /// HTTP GET source (P1): url, poll interval (0 = one-shot), and request
  /// headers. Headers are part of the source because some APIs select what they
  /// return by header — PostgREST picks its schema with `Accept-Profile`, and
  /// without it the same URL answers 404 (measured against a real feed).
  /// The trust anchor for https (empty string for http). There is no implicit
  /// system trust store: a spec is reviewed, so "which certificates do we
  /// trust" has to be visible in it.
  HttpSource(String, Int64, Array[(String, String)], String)
  /// Flexible JSON HTTP API source (POST/body, token acquisition, JSON items,
  /// pagination). See HttpApiSpec; plain GET `http` above stays unchanged.
  HttpApiSource(HttpApiSpec)
  /// WebSocket data source (client role): text/binary messages become records.
  WsSource(WsSourceSpec)
  /// Read newline-delimited text from standard input (P1).
  StdinSource
  /// Subscribe to an MQTT broker topic (P19); messages become records.
  MqttSource(String)
  /// Consume a Kafka topic partition (P20) — an interoperability
  /// endpoint, not a reference system.
  KafkaSource(String)
  /// Read this node's OWN topic log (P31/T116): the second half of a
  /// pipeline that hands records to another pipeline. The second String is
  /// the starting position, normalized at parse time to "beginning",
  /// "end", or "offset:<n>".
  ///
  /// A run is NOT a consumer-group member: it starts where the spec says
  /// every time, and progress is not committed anywhere. That is the honest
  /// boundary of this feature — durable progress belongs to groups (P9), and
  /// inventing a second progress store here would be a second answer to a
  /// question that already has one.
  TopicSource(String, String)
  /// Consume this node's topic AS A CONSUMER-GROUP MEMBER (P1-2c): the topic name
  /// and the group. Progress is the group's committed offsets — durable, and the
  /// only answer to "a task that must not lose what arrived while it was down"
  /// (a topic source commits nothing; `from: end` therefore drops the downtime).
  /// The semantics stay AT LEAST ONCE: the coordinator can hand the same
  /// partition to another member, and a window can be delivered twice.
  GroupSource(String, String)
}

///|
#derive(Debug, Eq, Show)
/// Incremental-start configuration declared by a source (`source.cursor`).
/// The cursor VALUE is host runtime state (apps/moonflux); the spec only declares
/// how the source interprets it and how a batch advances it. Unknown modes or
/// fields are refused at parse time.
pub(all) struct CursorSpec {
  /// "field" (http) or "offset" (file)
  mode : String
  /// http: record field whose max becomes the next cursor
  field : String
  /// http: cursor value used before any cursor has been stored
  initial : String
  /// file: what to do when the file shrinks or is replaced: refuse|restart
  on_rotate : String
}

///|
/// Deployment traps the platform can SEE, as text the operator should read.
///
/// The one that costs real money: a topic source that starts from the beginning
/// (or from a fixed offset), feeding a sink with an EXTERNAL side effect — a
/// webhook, an MQTT publish, a Kafka produce. A run commits no progress (see
/// TopicSource), so every restart re-delivers everything it has ever delivered.
/// Measured on a real deployment: an alert task whose source said
/// `from: beginning` re-sent the whole day's webhooks after each `systemd`
/// restart, and `Restart=always` made every crash a fresh burst.
///
/// The platform can see this in the spec, so it says so at apply time instead of
/// letting an operator discover it from a duplicate-delivery complaint. A
/// warning rather than a refusal: replaying into a side effect is a legitimate
/// thing to do on purpose (a rehearsal, a re-send), and the repo's rule is that
/// a risky mode must be VISIBLE, not forbidden (see the callout `mode` field).
pub fn replay_warnings(spec : PipelineSpec) -> Array[String] {
  let warnings : Array[String] = []
  match spec.source {
    TopicSource(name, from) => {
      let replay = from == "beginning" || from.has_prefix("offset:")
      if replay {
        let effect = match spec.sink {
          HttpSink(_, _, _, _, _) =>
            Some("an HTTP sink (a webhook or an API call)")
          MqttSink(_) => Some("an MQTT publish")
          KafkaSink(_) => Some("a Kafka produce")
          WsSink(_) => Some("a WebSocket send")
          FileSink(_) => Some("a file sink (an append to a local file)")
          _ => None
        }
        match effect {
          Some(what) =>
            warnings.push(
              "source topic \{name} starts from \{from} and the sink is \{what}: a run commits no progress, so EVERY restart re-delivers every record it already delivered. Use from: end (whatever arrives while the task is down is then lost — that is the trade), or keep the side effect behind a consumer group (P9).",
            )
          None => ()
        }
      }
    }
    _ => ()
  }
  warnings
}

///|
/// Placeholder expansion for a FLEET of points (P1-1). One template plus a list
/// of points becomes a task SET: the difference between "add another spec for
/// every tag" and "add a line".
///
///   { "template": <a Pipeline spec, with {name} / {point} / {index} inside its
///                   string values>,
///     "points": [ { "name": "inlet-cod", "point": "CN_进水COD",
///                   "target": "worker-a", "restart": "on-failure" }, ... ] }
///
/// Substitution happens on the PARSED JSON TREE, never on the text: a point name
/// containing a quote would otherwise break the document, and a template is data
/// like everything else.
///
/// Only `{identifier}` is a placeholder; every other brace is a literal —
/// decision 66's convention, reused rather than reinvented. An identifier-shaped
/// placeholder with no value is REFUSED, not left in place: it is a typo, and a
/// task running with `{ponit}` in its URL is worse than an apply that says so.
///
/// Returns the task-set document text, ready for the existing `--set` path, which
/// then applies ITS rules too (one topic per task, valid names, ...). This
/// function invents no second validator.
pub fn expand_points(text : String) -> Result[String, Array[SpecError]] {
  let errors : Array[SpecError] = []
  let root = @json.parse(text[0:text.length()]) catch {
    e =>
      return Err([
        SpecError::{
          path: "$",
          code: "bad-json",
          message: "points document: \{e}",
        },
      ])
  }
  let obj = match root {
    Object(o) => o
    _ =>
      return Err([
        SpecError::{
          path: "$",
          code: "bad-shape",
          message: "the points document must be an object with \"template\" and \"points\"",
        },
      ])
  }
  let template = match obj.get("template") {
    Some(t) => t
    None =>
      return Err([
        SpecError::{
          path: "$.template",
          code: "missing",
          message: "no template: there is nothing to expand",
        },
      ])
  }
  let points = match obj.get("points") {
    Some(Array(items)) =>
      if items.length() == 0 {
        return Err([
          SpecError::{
            path: "$.points",
            code: "empty",
            message: "no points: an empty fleet is a task set nobody asked for",
          },
        ])
      } else {
        items
      }
    _ =>
      return Err([
        SpecError::{
          path: "$.points",
          code: "missing",
          message: "no points array",
        },
      ])
  }
  let pipelines : Array[Json] = []
  let seen : Array[String] = []
  let mut index = 0
  for item in points {
    let entry = match item {
      Object(o) => o
      _ => {
        errors.push(SpecError::{
          path: "$.points[\{index}]",
          code: "bad-shape",
          message: "every point must be an object",
        })
        continue
      }
    }
    let name = match entry.get("name") {
      Some(String(n)) =>
        if n.length() == 0 {
          errors.push(SpecError::{
            path: "$.points[\{index}].name",
            code: "empty",
            message: "a point needs a task name",
          })
          continue
        } else {
          n
        }
      _ => {
        errors.push(SpecError::{
          path: "$.points[\{index}].name",
          code: "missing",
          message: "a point needs a task name: the run log, the schedule and the placement all key on it",
        })
        continue
      }
    }
    if list_has(seen, name) {
      errors.push(SpecError::{
        path: "$.points[\{index}].name",
        code: "duplicate",
        message: "two points want the task name \"\{name}\"; task names identify runs, so they must be unique",
      })
      continue
    }
    seen.push(name)
    let vars : Map[String, String] = {}
    vars["name"] = name
    vars["index"] = "\{index}"
    match entry.get("point") {
      Some(String(p)) => vars["point"] = p
      _ => ()
    }
    let missing : Array[String] = []
    let spec = substitute_placeholders(template, vars, missing)
    if missing.length() > 0 {
      for what in missing {
        errors.push(SpecError::{
          path: "$.template",
          code: "unknown-placeholder",
          message: "task \{name} uses an unknown placeholder \"\{what}\"; known placeholders are name, point and index",
        })
      }
      continue
    }
    let task : Map[String, Json] = {}
    task["pipeline"] = Json::string(name)
    task["spec"] = spec
    match entry.get("target") {
      Some(String(t)) => task["target"] = Json::string(t)
      _ => ()
    }
    match entry.get("restart") {
      Some(String(r)) => task["restart"] = Json::string(r)
      _ => ()
    }
    pipelines.push(Json::object(task))
    index = index + 1
  }
  if errors.length() > 0 {
    return Err(errors)
  }
  let out : Map[String, Json] = {}
  out["pipelines"] = Json::array(pipelines)
  Ok(Json::object(out).stringify())
}

///|
/// Replaces `{identifier}` placeholders inside every STRING of a JSON tree, and
/// records the identifier-shaped ones it could not resolve. Structural JSON is
/// untouched: a placeholder is text inside a value, never a key or a shape.
fn substitute_placeholders(
  json : Json,
  vars : Map[String, String],
  missing : Array[String],
) -> Json {
  match json {
    String(s) => Json::string(substitute_string(s, vars, missing))
    Array(items) => {
      let out : Array[Json] = []
      for item in items {
        out.push(substitute_placeholders(item, vars, missing))
      }
      Json::array(out)
    }
    Object(obj) => {
      let out : Map[String, Json] = {}
      for key, value in obj {
        out[key] = substitute_placeholders(value, vars, missing)
      }
      Json::object(out)
    }
    other => other
  }
}

///|
/// One string's placeholders. `{` without a matching `}` is a literal, and so is
/// any brace pair whose inside is not an identifier — that is what makes a JSON
/// body's braces safe to keep in a template (decision 66's lesson).
fn substitute_string(
  s : String,
  vars : Map[String, String],
  missing : Array[String],
) -> String {
  let mut acc = ""
  let n = s.length()
  let mut i = 0
  while i < n {
    let rest = s[i:n].to_owned()
    match rest.find("{") {
      None => {
        acc = acc + rest
        i = n
      }
      Some(k) => {
        let open = i + k
        acc = acc + s[i:open].to_owned()
        match s[open:n].to_owned().find("}") {
          None => {
            acc = acc + s[open:n].to_owned()
            i = n
          }
          Some(j) => {
            let close = open + j
            let inner = s[open + 1:close].to_owned()
            if is_placeholder_identifier(inner) {
              match vars.get(inner) {
                Some(v) => acc = acc + v
                None => {
                  acc = acc + s[open:close + 1].to_owned()
                  if !list_has(missing, inner) {
                    missing.push(inner)
                  }
                }
              }
              i = close + 1
            } else {
              // A literal `{` (a JSON body's, say): emit it and keep scanning ONE
              // character on, so a real placeholder INSIDE that body is still
              // replaced. Skipping to the matching `}` looked equivalent and was
              // not: `{"point":"{point}"}` came out unsubstituted (measured by the
              // test that reads the content back out of the tree).
              acc = acc + "{"
              i = open + 1
            }
          }
        }
      }
    }
  }
  acc
}

///|
/// Membership without the apps-side helper: core does not import apps, and this
/// file already lives without it.
fn list_has(items : Array[String], what : String) -> Bool {
  for item in items {
    if item == what {
      return true
    }
  }
  false
}

///|
/// Whether a brace pair's inside is a placeholder NAME: an ASCII identifier.
/// Checked on bytes, so a CJK point name can never be mistaken for one (its bytes
/// are all >= 0x80).
fn is_placeholder_identifier(s : String) -> Bool {
  if s.length() == 0 {
    return false
  }
  let bytes = @utf8.encode(s)
  for i = 0; i < bytes.length(); i = i + 1 {
    let b = bytes[i].to_int()
    let ok = if i == 0 {
      (b >= 65 && b <= 90) || (b >= 97 && b <= 122) || b == 95
    } else {
      (b >= 65 && b <= 90) ||
      (b >= 97 && b <= 122) ||
      (b >= 48 && b <= 57) ||
      b == 95
    }
    if !ok {
      return false
    }
  }
  true
}

///|
/// v1alpha1 transform nodes. `expr` runs the mbel expression engine
/// (per record); `wasm` runs a compiled operator module through the
/// sandbox ABI (per batch, P2) with the operator's own JSON config.
/// Both execute on the consumption path.
#derive(Debug, Eq, Show)
pub(all) enum TransformSpec {
  /// expression + the function set it may call ("" = no set). The
  /// reference sits on the node that uses it, not on the spec as a
  /// whole: a pipeline's transforms are independently authored, and a
  /// global key would quietly apply to nodes that never call it.
  ExprTransform(String, String)
  /// module path + operator config (compact JSON text, "{}" = none)
  WasmTransform(String, String)
  /// A trusted operator compiled into the moonflux binary, named by its
  /// catalog id (`std.upper@1.0.0`, version optional) plus its config
  /// (compact JSON text). Apply resolves the id against the embedded
  /// catalog AND the host's native registry, so a spec cannot name a
  /// module that is not compiled in. This is NOT a third-party loading
  /// path: untrusted code only ever arrives through WasmTransform.
  BuiltinTransform(String, String)
  /// ABI v2 scalar function name (P26): resolved through the node's
  /// scalar registry at apply time. The record's value is passed as
  /// one string argument; richer record-to-argument mapping awaits a
  /// real use case (the design's record-mapping boundary).
  ScalarTransform(String)
  /// A pattern for the kernel's own regex engine (P30/T111), used as a
  /// filter: a record passes when its value matches anywhere. `invert`
  /// keeps the records that do *not* match. The pattern is compiled at
  /// apply time, so an unsupported construct is a publish-time rejection
  /// instead of a per-record surprise.
  RegexTransform(String, Bool)
  /// A host-side HTTP callout (P30/T115). It is a HOST transform, not a
  /// guest one: guests have no imports, so they cannot reach the network,
  /// and putting the callout here keeps that structural fact intact.
  ///
  /// `mode` is REQUIRED and has no default: live / record / replay. A spec
  /// that calls the network without saying so is a spec whose determinism
  /// nobody chose, and "it happened to work when I ran it" is not a
  /// property a pipeline can be gated on.
  CalloutTransform(CalloutSpec)
  /// A record-level mbel node: filter and/or project, optional unnest (one
  /// input record -> many) and key rewrite. Expressions see `payload` (the
  /// decoded JSON object), `meta` (key/timestamp/headers_count) and, inside
  /// an unnest, `item`. This is a host mbel node (trusted expression asset),
  /// not a WASM operator; expressions stay the single mbel surface.
  RecordTransform(RecordSpec)
  /// A windowed two-input join: the left side is the pipeline's current
  /// record stream, the right side is the named extra source. Output payload
  /// is always {"left": <object|null>, "right": <object|null>}.
  JoinTransform(JoinSpec)
  /// A two-input as-of stream-table lookup: probes are the pipeline's current
  /// record stream, table updates come from a named extra source. A probe is
  /// enriched with the latest table row whose effective time is <= its probe
  /// time. Output payload is always
  /// {"probe": <object>, "table": <object|null>, "as_of": {...}}.
  AsOfTransform(AsOfSpec)
  /// A Result Event v1 envelope builder (Result Bus, R1): wraps each business
  /// result record into the `moonflux.result.v1` envelope for the result log.
  /// The config carries the env/tenant/pipeline identity plus the event
  /// mapping overrides; the per-record build/validation lives in core/result.
  ResultEventTransform(@result.ResultEventConfig)
}

///|
/// Configuration of a `join` transform (M2). Time fields are per side and
/// optional; without one the protocol record's timestamp is the event time.
#derive(Debug, Eq, Show)
pub(all) struct JoinSpec {
  /// Name of an entry in spec.sources.
  right : String
  /// inner | left | right | full | cross
  how : String
  /// Boolean mbel expression over left.* and right.*; required unless cross.
  on : String?
  /// Event-time pairing window in milliseconds (absolute difference).
  window_ms : Int64
  /// Optional per-side expressions producing the join partition key; equal
  /// keys share one persisted state bucket (constant "" when omitted).
  left_key : String?
  right_key : String?
  left_time_field : String?
  right_time_field : String?
  /// epoch_ms | iso8601 (for time fields; default epoch_ms).
  time_format : String
  /// Optional function-set name for `on`.
  functions : String
}

///|
/// Configuration of an `as-of` transform. Table updates are the extra source
/// named by `table`; probes are the primary (left) stream. `probe_time_field`
/// and `table_time_field` are optional JSON fields; omitted means the protocol
/// record timestamp. `max_versions` is the retained distinct effective times
/// per lookup key.
#derive(Debug, Eq, Show)
pub(all) struct AsOfSpec {
  /// Stable state identity, unique among as-of nodes in one pipeline.
  id : String
  /// Name of an entry in spec.sources carrying table updates.
  table : String
  /// mbel string expressions producing the lookup key for probes/table rows.
  probe_key : String
  table_key : String
  probe_time_field : String?
  table_time_field : String?
  /// epoch_ms | iso8601 (for configured time fields; default epoch_ms).
  time_format : String
  /// Distinct effective times retained per key (1..1024).
  max_versions : Int32
  /// Optional function-set name for the key expressions.
  functions : String
}

///|
/// Configuration of an `mbel-record` transform. Every expression field is
/// optional, but at least one of filter/project/unnest/key must be present
/// (a node that does nothing is a spec error, not a silent identity).
#derive(Debug, Eq, Show)
pub(all) struct RecordSpec {
  /// Boolean expression over the input record; false drops the record.
  filter : String?
  /// Output field name -> expression, in source order. The value is the
  /// JSON encoding of the expression result.
  project : Array[(String, String)]
  /// Expression yielding an array; each element becomes one output record.
  unnest : String?
  /// Expression yielding a string; replaces the output record key.
  key : String?
  /// Optional function-set name, like ExprTransform's second field.
  functions : String
  /// "fail" (default, whole batch fails) or "dead_letter" (bad records are
  /// written to spec.dead_letter.topic and good records continue).
  on_error : String
}

///|
/// One host-side HTTP callout (P30/T115).
#derive(Debug, Eq, Show)
pub(all) struct CalloutSpec {
  /// "GET" or "POST".
  method : String
  /// A URL template: `{field}` is a JSON scalar field of the record's value,
  /// `{value}` is the whole value text.
  url : String
  /// A POST body template (same placeholders). Empty for GET.
  body : String
  /// Request headers. A value of the form `${VAR}` is expanded from the
  /// node's environment at apply time — and never written to a cassette.
  headers : Array[(String, String)]
  /// "live" | "record" | "replay" (required).
  mode : String
  /// The cassette path (required for record and replay).
  cassette : String
  /// The outbound deadline, in milliseconds.
  timeout_ms : Int32
}

///|
#derive(Debug, Eq, Show)
pub(all) struct TopicSpec {
  name : String
}

///|
#derive(Debug, Eq, Show)
pub(all) enum SinkSpec {
  /// Write one line per record to standard output.
  StdoutSink
  /// Append one line per record (the record's value text) to a local file.
  /// The path is on the pipeline process's host; it is not a replicated
  /// cluster topic.
  FileSink(String)
  /// HTTP POST the batch (newline-joined values) to a URL (P1).
  /// HTTP POST sink: url, request headers and the trust anchor for https.
  /// Symmetric with the source because a real alert webhook is https and
  /// authenticates with a header (WeCom/DingTalk/Feishu all do).
  HttpSink(String, Array[(String, String)], String, Int32, Int32) // url, headers, ca, breaker_failures, breaker_cooldown_ms (0/0 = off)
  /// WebSocket data sink (client role): each record value is one message.
  WsSink(WsSinkSpec)
  /// Publish each record's value to an MQTT broker topic (P19).
  MqttSink(String)
  /// Publish each batch to a Kafka topic partition (P20).
  KafkaSink(String)
  /// Append each transformed batch to this node's own topic log (P31/T116)
  /// — what makes a pipeline the first half of a relay rather than a
  /// terminal consumer.
  TopicSink(String)
  /// Result Bus projection sink (R1): reads result-log records, validates
  /// Result Event v1 envelopes, applies the Projection Gate, publishes the
  /// passing events to MQTT (QoS 1, retain=false) and appends one projection
  /// ledger record per valid event. The config holds the MQTT URL/topic, the
  /// env/tenant/pipeline boundary and the policy.
  ResultProjection(@result.ResultProjectionSpec)
}

///|
/// The spec-level shape check for a WebSocket URL: ws:// or wss:// with a
/// non-empty authority (no embedded credentials; use headers) and optional
/// path/query. The connector validates the port; wss requires ca at parse.
fn ws_url_ok(url : String) -> Bool {
  let (skip, rest) = if url.has_prefix("wss://") && url.length() > 6 {
    (6, url[6:url.length()].to_owned())
  } else if url.has_prefix("ws://") && url.length() > 5 {
    (5, url[5:url.length()].to_owned())
  } else {
    return false
  }
  let _ = skip
  let before_query = match rest.split_once("?") {
    Some((head, _)) => head.to_owned()
    None => rest
  }
  let authority = match before_query.split_once("/") {
    Some((authority, _)) => authority.to_owned()
    None => before_query
  }
  if authority.length() == 0 {
    return false
  }
  for i in 0..<authority.length() {
    let ch = authority.unsafe_get(i)
    if ch == '@' || ch == '\r' || ch == '\n' {
      return false
    }
  }
  let (host, port_text) = match authority.rev_split_once(":") {
    Some((host, port)) => (host.to_owned(), Some(port.to_owned()))
    None => (authority, None)
  }
  if host.length() == 0 {
    return false
  }
  match port_text {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(port) => if port <= 0 || port > 65535 { return false }
        Err(_) => return false
      }
    None => ()
  }
  // Path/query CR/LF injection is also refused before the connector builds
  // the handshake request.
  for i in 0..<before_query.length() {
    let ch = before_query.unsafe_get(i)
    if ch == '\r' || ch == '\n' {
      return false
    }
  }
  true
}

///|
fn ws_headers_ok(headers : Array[(String, String)]) -> Bool {
  for header in headers {
    let name = header.0.to_lower()
    if name == "host" ||
      name == "upgrade" ||
      name == "connection" ||
      name == "sec-websocket-key" ||
      name == "sec-websocket-version" ||
      name == "sec-websocket-extensions" ||
      name == "sec-websocket-accept" {
      return false
    }
  }
  true
}

///|
/// The spec-level shape check for an MQTT URL: mqtt:// plain or mqtts://

///|
/// The spec-level shape check for an MQTT URL: mqtt:// plain or mqtts://
/// TLS (which requires ?ca=). The optional query accepts qos, retain and the
/// will_* settings; unknown keys are refused here, where the operator can
/// still see the typo.
fn mqtt_url_ok(url : String) -> Bool {
  let (tls, skip) = if url.has_prefix("mqtts://") && url.length() > 8 {
    (true, 8)
  } else if url.has_prefix("mqtt://") && url.length() > 7 {
    (false, 7)
  } else {
    return false
  }
  let rest = url[skip:url.length()].to_owned()
  let (head, query) = match rest.split_once("?") {
    Some((head, query)) => (head.to_owned(), query.to_owned())
    None => (rest, "")
  }
  let (authority, topic) = match head.split_once("/") {
    Some((authority, topic)) => (authority.to_owned(), topic.to_owned())
    None => return false
  }
  if authority.length() == 0 || topic.length() == 0 {
    return false
  }
  let mut has_ca = false
  let mut has_will_topic = false
  let mut has_will_dep = false
  if query.length() > 0 {
    for pair in query.split("&") {
      if pair.length() == 0 {
        continue
      }
      let (key, value) = match pair.split_once("=") {
        Some((key, value)) => (key.to_owned(), value.to_owned())
        None => (pair.to_owned(), "")
      }
      match key {
        "ca" => if value.length() == 0 { return false } else { has_ca = true }
        "qos" => if value != "0" && value != "1" { return false }
        "retain" =>
          if value != "0" && value != "1" && value != "true" && value != "false" {
            return false
          }
        "will_qos" => {
          if value != "0" && value != "1" {
            return false
          }
          if value == "1" {
            has_will_dep = true
          }
        }
        "will_retain" => {
          if value != "0" && value != "1" && value != "true" && value != "false" {
            return false
          }
          if value == "1" || value == "true" {
            has_will_dep = true
          }
        }
        "will_topic" =>
          if value.length() == 0 {
            return false
          } else {
            has_will_topic = true
          }
        "will_payload" => has_will_dep = true
        _ => return false
      }
    }
  }
  if tls && !has_ca {
    return false
  }
  if !tls && has_ca {
    return false
  }
  if !has_will_topic && has_will_dep {
    return false
  }
  true
}

///|
/// The spec-level shape check for a Kafka URL (P20 + decision 254 hardening):
/// kafka:// or kafkas:// (TLS requires ?ca=), topic, and the connector's
/// parameters: partition, from, compression, ca, sasl=plain and acks. Unknown
/// keys are refused here, where a typo is still cheap.
fn kafka_url_ok(url : String) -> Bool {
  let (tls, skip) = if url.has_prefix("kafkas://") && url.length() > 9 {
    (true, 9)
  } else if url.has_prefix("kafka://") && url.length() > 8 {
    (false, 8)
  } else {
    return false
  }
  let rest = url[skip:url.length()].to_owned()
  let (head, query) = match rest.split_once("?") {
    Some((head, query)) => (head.to_owned(), query.to_owned())
    None => (rest, "")
  }
  let (authority, topic) = match head.split_once("/") {
    Some((authority, topic)) => (authority.to_owned(), topic.to_owned())
    None => return false
  }
  if authority.length() == 0 || topic.length() == 0 {
    return false
  }
  let mut has_credentials = false
  match authority.split_once("@") {
    Some((userinfo, _)) =>
      match userinfo.split_once(":") {
        Some((user, password)) =>
          if user.length() > 0 && password.length() > 0 {
            has_credentials = true
          }
        None => ()
      }
    None => ()
  }
  let mut has_ca = false
  let mut has_sasl = false
  let mut has_group = false
  let mut has_partition = false
  let mut has_partitions = false
  let mut acks_all = false
  let mut idempotent = false
  let mut transactional = false
  let mut has_transactional_id = false
  let mut group_tuning = false
  let mut session_timeout_ms = 10000
  let mut rebalance_timeout_ms = 10000
  let mut heartbeat_ms = 3000
  if query.length() > 0 {
    for pair in query.split("&") {
      let pair = pair.to_owned()
      match pair.split_once("=") {
        Some((key, value)) =>
          match key.to_owned() {
            "partition" => {
              has_partition = true
              match
                (Ok(@string.parse_int(value.to_owned())) catch { e => Err(e) }) {
                Ok(n) => if n < 0 { return false }
                Err(_) => return false
              }
            }
            "partitions" => {
              if value.length() == 0 || value == "all" {
                return false
              }
              has_partitions = true
              let parsed : Array[Int32] = []
              for piece in value.split(",") {
                let piece = piece.to_owned()
                match (Ok(@string.parse_int(piece)) catch { e => Err(e) }) {
                  Ok(n) =>
                    if n < 0 || parsed.contains(n) || parsed.length() >= 1024 {
                      return false
                    } else {
                      parsed.push(n)
                    }
                  Err(_) => return false
                }
              }
            }
            "from" =>
              match value.to_owned() {
                "earliest" | "latest" => ()
                other =>
                  match (Ok(@string.parse_int(other)) catch { e => Err(e) }) {
                    Ok(n) => if n < 0 { return false }
                    Err(_) => return false
                  }
              }
            // compression (P25): gzip is the one codec both this
            // platform and real brokers ship; unknown codecs are
            // refused at apply time, not discovered at run time
            "compression" =>
              match value.to_owned() {
                "gzip" | "none" => ()
                _ => return false
              }
            "ca" =>
              if value.length() == 0 {
                return false
              } else {
                has_ca = true
              }
            "sasl" =>
              if value == "plain" {
                has_sasl = true
              } else {
                return false
              }
            "acks" =>
              match value.to_owned() {
                "all" | "-1" => acks_all = true
                "0" | "1" => acks_all = false
                _ => return false
              }
            "idempotent" =>
              match value.to_owned() {
                "true" => idempotent = true
                "false" => idempotent = false
                _ => return false
              }
            "transactional" =>
              match value.to_owned() {
                "true" => transactional = true
                "false" => transactional = false
                _ => return false
              }
            "transactional_id" =>
              if value.length() == 0 || value.length() > 255 {
                return false
              } else {
                has_transactional_id = true
              }
            "isolation" =>
              match value.to_owned() {
                "read_committed" | "read_uncommitted" => ()
                _ => return false
              }
            "group" =>
              if value.length() == 0 || value.length() > 255 {
                return false
              } else {
                has_group = true
              }
            "session_timeout_ms" =>
              match
                (Ok(@string.parse_int(value.to_owned())) catch { e => Err(e) }) {
                Ok(n) if n >= 1000 && n <= 300000 => {
                  session_timeout_ms = n
                  group_tuning = true
                }
                _ => return false
              }
            "rebalance_timeout_ms" =>
              match
                (Ok(@string.parse_int(value.to_owned())) catch { e => Err(e) }) {
                Ok(n) if n >= 1000 && n <= 600000 => {
                  rebalance_timeout_ms = n
                  group_tuning = true
                }
                _ => return false
              }
            "heartbeat_ms" =>
              match
                (Ok(@string.parse_int(value.to_owned())) catch { e => Err(e) }) {
                Ok(n) if n >= 100 && n <= 300000 => {
                  heartbeat_ms = n
                  group_tuning = true
                }
                _ => return false
              }
            _ => return false
          }
        None => return false
      }
    }
  }
  if tls && !has_ca {
    return false
  }
  if !tls && has_ca {
    return false
  }
  if has_sasl && !tls {
    return false
  }
  if has_sasl && !has_credentials {
    return false
  }
  if has_credentials && !has_sasl {
    return false
  }
  if has_partition && has_partitions {
    return false
  }
  if idempotent && !acks_all {
    return false
  }
  if transactional && !acks_all {
    return false
  }
  if transactional && !has_transactional_id {
    return false
  }
  if has_transactional_id && !transactional {
    return false
  }
  if group_tuning && !has_group {
    return false
  }
  if has_group {
    if heartbeat_ms * 3 > session_timeout_ms {
      return false
    }
    if rebalance_timeout_ms < session_timeout_ms {
      return false
    }
  }
  true
}

///|
/// True when the URL's query contains `name=...`. Used by sink validation for
/// parameters that only make sense on a source (multi-partition fanout).
fn kafka_url_has_param(url : String, name : String) -> Bool {
  let rest = match url.split_once("?") {
    Some((_head, query)) => query.to_owned()
    None => return false
  }
  if rest.length() == 0 {
    return false
  }
  for pair in rest.split("&") {
    let pair = pair.to_owned()
    match pair.split_once("=") {
      Some((key, _)) if key.to_owned() == name => return true
      _ => ()
    }
  }
  false
}

///|
/// Opt-in host event-time watermark policy. The host reads `field` from each
/// primary-source record (epoch milliseconds or ISO-8601 text), tracks the
/// running maximum, and emits a watermark at `max_event_ts -
/// max_out_of_orderness_ms`. It never reads a clock for this channel.
#derive(Debug, Eq, Show)
pub(all) struct WatermarkEventTime {
  field : String
  format : String
  max_out_of_orderness_ms : Int64
}

///|
#derive(Debug, Eq, Show)
pub(all) struct PipelineSpec {
  metadata_name : String
  source : SourceSpec
  /// Named extra sources used as join inputs. The primary `source` is still
  /// the left/streaming input; these are the right sides.
  sources : Array[(String, SourceSpec)]
  /// Source cursor declarations, keyed by source name ("source" for the
  /// primary, the extra-source name otherwise). Absent = no cursor semantics.
  cursors : Array[(String, CursorSpec)]
  transforms : Array[TransformSpec]
  topic : TopicSpec
  /// Primary sink (first of `sinks`); kept for source compatibility.
  sink : SinkSpec
  /// All configured sinks in declaration order (legacy `sink` is one item).
  sinks : Array[SinkSpec]
  /// Optional dead-letter topic (the mbel-record on_error="dead_letter"
  /// destination). Validated distinct from data/state/sink topics.
  dead_letter : String?
  /// The topic a stateful operator node keeps its state in: a keyed log
  /// the host caches and compacts, never a second source of truth
  /// (docs/operator-abi-v3-state.md). None means the spec declares no
  /// state, and a stateful module in the chain is then refused at apply
  /// time rather than silently running without it (P30/T114).
  state : String?
  /// Optional explicit state scope: the first component of the per-node state
  /// namespace. None = the pipeline name (per-pipeline isolation). Two pipelines
  /// sharing a state topic and a scope deliberately share operator state.
  state_scope : String?
  /// Optional host watermark policy: emit an explicit watermark after this
  /// many idle milliseconds. The host clock is used only here, never in the
  /// core or an operator.
  watermark_idle_ms : Int64?
  /// Explicit end-of-input flush: close all open time windows when finite
  /// inputs are exhausted. Off by default so existing streaming/file semantics
  /// stay unchanged until the spec asks for it.
  watermark_eof_flush : Bool
  /// Optional opt-in event-time watermark policy (separate from idle/EOF).
  watermark_event_time : WatermarkEventTime?
  /// Explicit per-sink outbox: batch/sink delivery progress lives in the state
  /// topic so a crash resumes only unfinished sinks, and each batch carries a
  /// stable idempotency key for receivers that deduplicate.
  outbox : Bool
  /// C4 opt-in transactional mode (`delivery.transactional: true`). Only the
  /// narrow closed loop is accepted: a topic or group source, row transforms
  /// (stateless or stateful guests), one internal topic sink, no extra sources,
  /// DLQ, callout, outbox, watermark or multi-sink. The pipeline runner writes
  /// output, state and offsets in one C2/C3 transaction; default paths stay
  /// at-least-once and report `transactions=unsupported` in the plan.
  transactional : Bool
}

///|
/// Shared rule for a required string field whose value must equal
/// `expected`: pushes exactly one error (bad-type / missing-field /
/// `code`) when violated.
fn expect_fixed_string(
  obj : Map[String, Json],
  path : String,
  key : String,
  expected : String,
  code : String,
  errors : Array[SpecError],
) -> Unit {
  match obj.get(key) {
    Some(String(s)) =>
      if s != expected {
        errors.push(SpecError::{
          path,
          code,
          message: "expected \"\{expected}\", got \"\{s}\"",
        })
      }
    Some(_) =>
      errors.push(SpecError::{
        path,
        code: "bad-type",
        message: "must be a string",
      })
    None =>
      errors.push(SpecError::{
        path,
        code: "missing-field",
        message: "required",
      })
  }
}

///|
/// Parses one `mbel-record` transform. Every expression is optional, but
/// at least one of filter/project/unnest/key must be present; an empty
/// expression, a non-string project value or an unknown key is a spec error
/// here rather than a surprise while the pipeline runs.
fn parse_record_spec(
  t : Map[String, Json],
  path : String,
  errors : Array[SpecError],
) -> RecordSpec? {
  let mut valid = true
  let filter : String? = match t.get("filter") {
    None => None
    Some(String(s)) =>
      if s.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.filter",
          code: "bad-value",
          message: "filter must not be empty",
        })
        valid = false
        None
      } else {
        Some(s)
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.filter",
        code: "bad-type",
        message: "filter must be a string expression",
      })
      valid = false
      None
    }
  }
  let project : Array[(String, String)] = match t.get("project") {
    None => []
    Some(Object(m)) => {
      let out : Array[(String, String)] = []
      for pair in m {
        let (name, value) = pair
        if name.length() == 0 {
          errors.push(SpecError::{
            path: "\{path}.project",
            code: "bad-value",
            message: "project field names must not be empty",
          })
          valid = false
        } else {
          match value {
            String(expr) =>
              if expr.length() == 0 {
                errors.push(SpecError::{
                  path: "\{path}.project.\{name}",
                  code: "bad-value",
                  message: "project expressions must not be empty",
                })
                valid = false
              } else {
                out.push((name, expr))
              }
            _ => {
              errors.push(SpecError::{
                path: "\{path}.project.\{name}",
                code: "bad-type",
                message: "project values must be expression strings",
              })
              valid = false
            }
          }
        }
      }
      out
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.project",
        code: "bad-type",
        message: "project must be an object mapping field names to expressions",
      })
      valid = false
      []
    }
  }
  let unnest : String? = match t.get("unnest") {
    None => None
    Some(String(s)) =>
      if s.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.unnest",
          code: "bad-value",
          message: "unnest must not be empty",
        })
        valid = false
        None
      } else {
        Some(s)
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.unnest",
        code: "bad-type",
        message: "unnest must be a string expression",
      })
      valid = false
      None
    }
  }
  let key : String? = match t.get("key") {
    None => None
    Some(String(s)) =>
      if s.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.key",
          code: "bad-value",
          message: "key must not be empty",
        })
        valid = false
        None
      } else {
        Some(s)
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.key",
        code: "bad-type",
        message: "key must be a string expression",
      })
      valid = false
      None
    }
  }
  let functions = match t.get("functions") {
    None => ""
    Some(String(name)) =>
      if name.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.functions",
          code: "bad-value",
          message: "functions must name a function set",
        })
        valid = false
        ""
      } else {
        name
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.functions",
        code: "bad-type",
        message: "functions must be a string (a function set name)",
      })
      valid = false
      ""
    }
  }
  let on_error = match t.get("on_error") {
    None => "fail"
    Some(String(s)) =>
      if s == "fail" || s == "dead_letter" {
        s
      } else {
        errors.push(SpecError::{
          path: "\{path}.on_error",
          code: "bad-value",
          message: "on_error must be fail or dead_letter",
        })
        valid = false
        "fail"
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.on_error",
        code: "bad-type",
        message: "on_error must be a string",
      })
      valid = false
      "fail"
    }
  }
  if valid &&
    filter is None &&
    project.length() == 0 &&
    unnest is None &&
    key is None {
    errors.push(SpecError::{
      path,
      code: "missing-field",
      message: "mbel-record needs at least one of filter, project, unnest or key",
    })
    valid = false
  }
  if valid {
    Some(RecordSpec::{ filter, project, unnest, key, functions, on_error, })
  } else {
    None
  }
}

///|
/// Parses one `join` transform. The right source name is checked by the
/// compiler when the spec is applied — the schema here guarantees the shape
/// (non-empty name, known join kind, positive window, on-expression where
/// required) so no malformed join reaches a run.
fn parse_join_spec(
  t : Map[String, Json],
  path : String,
  errors : Array[SpecError],
) -> JoinSpec? {
  let mut valid = true
  let right = match t.get("right") {
    Some(String(s)) =>
      if s.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.right",
          code: "bad-value",
          message: "right source name must not be empty",
        })
        valid = false
        ""
      } else {
        s
      }
    _ => {
      errors.push(SpecError::{
        path: "\{path}.right",
        code: "missing-field",
        message: "join requires right (a name in spec.sources)",
      })
      valid = false
      ""
    }
  }
  let how = match t.get("how") {
    Some(String(s)) =>
      if s == "inner" ||
        s == "left" ||
        s == "right" ||
        s == "full" ||
        s == "cross" {
        s
      } else {
        errors.push(SpecError::{
          path: "\{path}.how",
          code: "bad-value",
          message: "how must be inner, left, right, full or cross",
        })
        valid = false
        ""
      }
    _ => {
      errors.push(SpecError::{
        path: "\{path}.how",
        code: "missing-field",
        message: "join requires how (inner, left, right, full or cross)",
      })
      valid = false
      ""
    }
  }
  let on : String? = match t.get("on") {
    None => {
      if valid && how != "cross" {
        errors.push(SpecError::{
          path: "\{path}.on",
          code: "missing-field",
          message: "join requires on unless how is cross",
        })
        valid = false
      }
      None
    }
    Some(String(s)) =>
      if s.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.on",
          code: "bad-value",
          message: "on must not be empty",
        })
        valid = false
        None
      } else {
        Some(s)
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.on",
        code: "bad-type",
        message: "on must be a string expression",
      })
      valid = false
      None
    }
  }
  let window_ms = match t.get("window_ms") {
    Some(Number(n, ..)) => {
      let v = n.to_int64()
      if v.to_double() != n || v <= 0L || v > 315576000000L {
        errors.push(SpecError::{
          path: "\{path}.window_ms",
          code: "bad-value",
          message: "window_ms must be a positive integer up to 10 years",
        })
        valid = false
        0L
      } else {
        v
      }
    }
    _ => {
      errors.push(SpecError::{
        path: "\{path}.window_ms",
        code: "missing-field",
        message: "join requires a positive window_ms",
      })
      valid = false
      0L
    }
  }
  let optional_field = fn(key : String) -> String? {
    match t.get(key) {
      None => None
      Some(String(s)) =>
        if s.length() == 0 {
          errors.push(SpecError::{
            path: "\{path}.\{key}",
            code: "bad-value",
            message: "\{key} must not be empty",
          })
          valid = false
          None
        } else {
          Some(s)
        }
      Some(_) => {
        errors.push(SpecError::{
          path: "\{path}.\{key}",
          code: "bad-type",
          message: "\{key} must be a string",
        })
        valid = false
        None
      }
    }
  }
  let left_time_field = optional_field("left_time_field")
  let right_time_field = optional_field("right_time_field")
  let left_key = optional_field("left_key")
  let right_key = optional_field("right_key")
  let time_format = match t.get("time_format") {
    None => "epoch_ms"
    Some(String(s)) =>
      if s == "epoch_ms" || s == "iso8601" {
        s
      } else {
        errors.push(SpecError::{
          path: "\{path}.time_format",
          code: "bad-value",
          message: "time_format must be epoch_ms or iso8601",
        })
        valid = false
        ""
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.time_format",
        code: "bad-type",
        message: "time_format must be a string",
      })
      valid = false
      ""
    }
  }
  let functions = match t.get("functions") {
    None => ""
    Some(String(s)) =>
      if s.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.functions",
          code: "bad-value",
          message: "functions must name a function set",
        })
        valid = false
        ""
      } else {
        s
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.functions",
        code: "bad-type",
        message: "functions must be a string (a function set name)",
      })
      valid = false
      ""
    }
  }
  if valid {
    Some(JoinSpec::{
      right,
      how,
      on,
      window_ms,
      left_key,
      right_key,
      left_time_field,
      right_time_field,
      time_format,
      functions,
    })
  } else {
    None
  }
}

///|
/// The stable as-of state identity. Restricted to a slash-free identifier so
/// it can be a state-key path component without escaping.
fn valid_asof_id(text : String) -> Bool {
  let n = text.length()
  if n == 0 || n > 64 {
    return false
  }
  for i in 0..<n {
    let c = text[i]
    let alnum = (c >= 'a' && c <= 'z') ||
      (c >= 'A' && c <= 'Z') ||
      (c >= '0' && c <= '9')
    if i == 0 {
      if !alnum {
        return false
      }
    } else if !(alnum || c == '.' || c == '_' || c == '-') {
      return false
    }
  }
  true
}

///|
/// Parses one `as-of` transform. Source-reference and duplicate-id checks run
/// after all transforms are parsed, so a typo or collision is reported at the
/// transform's own path before the spec can reach a run.
fn parse_asof_spec(
  t : Map[String, Json],
  path : String,
  errors : Array[SpecError],
) -> AsOfSpec? {
  let mut valid = true
  let id = match t.get("id") {
    Some(String(s)) =>
      if valid_asof_id(s) {
        s
      } else {
        errors.push(SpecError::{
          path: "\{path}.id",
          code: "bad-value",
          message: "id must be 1..64 chars of [A-Za-z0-9][A-Za-z0-9._-]*",
        })
        valid = false
        ""
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.id",
        code: "bad-type",
        message: "id must be a string",
      })
      valid = false
      ""
    }
    None => {
      errors.push(SpecError::{
        path: "\{path}.id",
        code: "missing-field",
        message: "as-of requires id (a stable unique state identity)",
      })
      valid = false
      ""
    }
  }
  let table = match t.get("table") {
    Some(String(s)) =>
      if s.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.table",
          code: "bad-value",
          message: "table source name must not be empty",
        })
        valid = false
        ""
      } else {
        s
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.table",
        code: "bad-type",
        message: "table must be a source name string",
      })
      valid = false
      ""
    }
    None => {
      errors.push(SpecError::{
        path: "\{path}.table",
        code: "missing-field",
        message: "as-of requires table (a name in spec.sources)",
      })
      valid = false
      ""
    }
  }
  let required_expr = fn(key : String) -> String {
    match t.get(key) {
      Some(String(s)) =>
        if s.length() == 0 {
          errors.push(SpecError::{
            path: "\{path}.\{key}",
            code: "bad-value",
            message: "\{key} must not be empty",
          })
          valid = false
          ""
        } else {
          s
        }
      Some(_) => {
        errors.push(SpecError::{
          path: "\{path}.\{key}",
          code: "bad-type",
          message: "\{key} must be a string expression",
        })
        valid = false
        ""
      }
      None => {
        errors.push(SpecError::{
          path: "\{path}.\{key}",
          code: "missing-field",
          message: "as-of requires \{key}",
        })
        valid = false
        ""
      }
    }
  }
  let probe_key = required_expr("probe_key")
  let table_key = required_expr("table_key")
  let optional_field = fn(key : String) -> String? {
    match t.get(key) {
      None => None
      Some(String(s)) =>
        if s.length() == 0 {
          errors.push(SpecError::{
            path: "\{path}.\{key}",
            code: "bad-value",
            message: "\{key} must not be empty",
          })
          valid = false
          None
        } else {
          Some(s)
        }
      Some(_) => {
        errors.push(SpecError::{
          path: "\{path}.\{key}",
          code: "bad-type",
          message: "\{key} must be a string",
        })
        valid = false
        None
      }
    }
  }
  let probe_time_field = optional_field("probe_time_field")
  let table_time_field = optional_field("table_time_field")
  let time_format = match t.get("time_format") {
    None => "epoch_ms"
    Some(String(s)) =>
      if s == "epoch_ms" || s == "iso8601" {
        s
      } else {
        errors.push(SpecError::{
          path: "\{path}.time_format",
          code: "bad-value",
          message: "time_format must be epoch_ms or iso8601",
        })
        valid = false
        ""
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.time_format",
        code: "bad-type",
        message: "time_format must be a string",
      })
      valid = false
      ""
    }
  }
  let max_versions : Int32 = match t.get("max_versions") {
    None => 8
    Some(Number(n, ..)) => {
      let v = n.to_int64()
      if v.to_double() != n || v < 1L || v > 1024L {
        errors.push(SpecError::{
          path: "\{path}.max_versions",
          code: "bad-value",
          message: "max_versions must be an integer between 1 and 1024",
        })
        valid = false
        8
      } else {
        v.to_int()
      }
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.max_versions",
        code: "bad-type",
        message: "max_versions must be a number",
      })
      valid = false
      8
    }
  }
  let functions = match t.get("functions") {
    None => ""
    Some(String(s)) =>
      if s.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.functions",
          code: "bad-value",
          message: "functions must name a function set",
        })
        valid = false
        ""
      } else {
        s
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.functions",
        code: "bad-type",
        message: "functions must be a string (a function set name)",
      })
      valid = false
      ""
    }
  }
  if valid {
    Some(AsOfSpec::{
      id,
      table,
      probe_key,
      table_key,
      probe_time_field,
      table_time_field,
      time_format,
      max_versions,
      functions,
    })
  } else {
    None
  }
}

///|
/// Parses and validates a PipelineSpec document. Returns every
/// validation error found (empty list means success is impossible:
/// an `Err` always carries at least one error).
pub fn parse_spec(text : String) -> Result[PipelineSpec, Array[SpecError]] {
  let errors : Array[SpecError] = []
  let json = @json.parse(text[0:text.length()]) catch {
    e =>
      return Err([
        SpecError::{ path: "$", code: "invalid-json", message: "\{e}", },
      ])
  }
  if json is Object(root) {
    reject_unknown_keys(
      "$",
      root,
      ["apiVersion", "kind", "metadata", "spec"],
      errors,
    )
    // apiVersion + kind: required strings with fixed values
    expect_fixed_string(
      root,
      "$.apiVersion",
      "apiVersion",
      SPEC_API_VERSION,
      "bad-api-version",
      errors,
    )
    expect_fixed_string(root, "$.kind", "kind", SPEC_KIND, "bad-kind", errors)
    // metadata.name
    let name = match root.get("metadata") {
      Some(Object(meta)) => {
        reject_unknown_keys("$.metadata", meta, ["name"], errors)
        match meta.get("name") {
          Some(String(s)) =>
            if is_dns_label(s) {
              Some(s)
            } else {
              errors.push(SpecError::{
                path: "$.metadata.name",
                code: "bad-name",
                message: "must be a DNS-1123 label ([a-z0-9]([-a-z0-9]*[a-z0-9])?, max 63)",
              })
              None
            }
          _ => {
            errors.push(SpecError::{
              path: "$.metadata.name",
              code: "missing-field",
              message: "required string",
            })
            None
          }
        }
      }
      _ => {
        errors.push(SpecError::{
          path: "$.metadata",
          code: "missing-field",
          message: "required object",
        })
        None
      }
    }
    // spec.*
    let parsed_body = match root.get("spec") {
      Some(Object(body)) => {
        reject_unknown_keys(
          "$.spec",
          body,
          [
            "source", "sources", "transforms", "topic", "sink", "sinks", "state",
            "dead_letter", "watermark", "delivery",
          ],
          errors,
        )
        parse_body(body, errors)
      }
      _ => {
        errors.push(SpecError::{
          path: "$.spec",
          code: "missing-field",
          message: "required object",
        })
        None
      }
    }
    match (name, parsed_body) {
      (
        Some(name),
        Some(
          (
            source,
            sources,
            cursors,
            transforms,
            topic,
            sink,
            sinks,
            state,
            state_scope,
            dead_letter,
            watermark_idle_ms,
            watermark_eof_flush,
            watermark_event_time,
            outbox,
            transactional,
          ),
        ),
      ) => {
        if state is None {
          if transforms.iter().any(fn(t) { t is JoinTransform(_) }) {
            errors.push(SpecError::{
              path: "$.spec.state",
              code: "missing-field",
              message: "join transforms require a state topic (join state is persisted there)",
            })
          }
          if transforms.iter().any(fn(t) { t is AsOfTransform(_) }) {
            errors.push(SpecError::{
              path: "$.spec.state",
              code: "missing-field",
              message: "as-of transforms require a state topic (table versions are persisted there)",
            })
          }
        }
        let uses_dlq = transforms
          .iter()
          .any(fn(t) {
            match t {
              RecordTransform(r) => r.on_error == "dead_letter"
              _ => false
            }
          })
        if uses_dlq && dead_letter is None {
          errors.push(SpecError::{
            path: "$.spec.dead_letter",
            code: "missing-field",
            message: "mbel-record on_error=\"dead_letter\" requires spec.dead_letter.topic",
          })
        }
        if outbox && state is None {
          errors.push(SpecError::{
            path: "$.spec.delivery.outbox",
            code: "missing-field",
            message: "outbox requires spec.state.topic (delivery progress lives in the state topic)",
          })
        }
        if transactional {
          // C4/C5a narrow closed loop: topic/group source -> row transforms
          // -> one or more internal topic sinks (linear fan-out or a graph
          // whose branches/merges end in internal topic sinks). Everything
          // outside it is refused by name here, before an apply or a plan can
          // accept it.
          let txn_err = fn(message : String) {
            errors.push(SpecError::{
              path: "$.spec.delivery.transactional",
              code: "unsupported-transactional",
              message,
            })
          }
          let src_topic = match source {
            TopicSource(name, _) => Some(name)
            GroupSource(name, _) => Some(name)
            _ => {
              txn_err(
                "transactional mode supports only a topic or group source; this spec's source is not one",
              )
              None
            }
          }
          // C5a: one or more internal topic sinks; they are distinct and
          // distinct from the source and state topics. The same transformed
          // batch is fanned out to every sink (linear) or routed per sink
          // node (graph); all of them join the one transaction.
          if sinks.length() == 0 {
            txn_err(
              "transactional mode requires at least one internal topic sink",
            )
          } else {
            let sink_names : Array[String] = []
            for s in sinks {
              match s {
                TopicSink(name) => {
                  sink_names.push(name)
                  match src_topic {
                    Some(src) =>
                      if src == name {
                        txn_err(
                          "transactional mode cannot read and write the same topic ('\{name}'): the input and sink topics must differ",
                        )
                      }
                    None => ()
                  }
                }
                _ =>
                  txn_err(
                    "transactional mode supports only internal topic sinks (sink.type = \"topic\"); external/file/stdout/MQTT/WS/Kafka/result sinks are not transactional",
                  )
              }
            }
            for i = 0; i < sink_names.length(); i = i + 1 {
              for j = i + 1; j < sink_names.length(); j = j + 1 {
                if sink_names[i] == sink_names[j] {
                  txn_err(
                    "transactional mode requires distinct sink topics; '\{sink_names[i]}' is declared more than once",
                  )
                }
              }
            }
            match state {
              Some(state_topic) =>
                for name in sink_names {
                  if state_topic == name {
                    txn_err(
                      "transactional mode requires the state topic and sink topic to differ ('\{state_topic}')",
                    )
                  }
                }
              None => ()
            }
          }
          if sources.length() > 0 {
            txn_err(
              "transactional mode does not support extra sources/joins; remove spec.sources",
            )
          }
          if cursors.length() > 0 {
            txn_err(
              "transactional mode does not support source cursors; remove spec.cursors",
            )
          }
          if dead_letter is Some(_) {
            txn_err(
              "transactional mode does not include dead-letter writes; remove spec.dead_letter",
            )
          }
          if outbox {
            txn_err(
              "transactional mode replaces delivery.outbox; delivery.outbox and delivery.transactional cannot both be true",
            )
          }
          if watermark_idle_ms is Some(_) ||
            watermark_eof_flush ||
            watermark_event_time is Some(_) {
            txn_err(
              "transactional mode does not support watermark policies yet; remove spec.watermark",
            )
          }
          for t in transforms {
            match t {
              CalloutTransform(_) =>
                txn_err(
                  "transactional mode does not include host HTTP callouts; remove the callout transform",
                )
              JoinTransform(_) =>
                txn_err(
                  "transactional mode does not support join transforms; remove the join transform",
                )
              AsOfTransform(_) =>
                txn_err(
                  "transactional mode does not support as-of transforms; remove the as-of transform",
                )
              _ => ()
            }
          }
          match (state, src_topic) {
            (Some(state_topic), Some(src)) =>
              if state_topic == src {
                txn_err(
                  "transactional mode requires the state topic and source topic to differ ('\{state_topic}')",
                )
              }
            _ => ()
          }
        }
        if errors.is_empty() {
          Ok(PipelineSpec::{
            metadata_name: name,
            source,
            sources,
            cursors,
            transforms,
            topic,
            sink,
            sinks,
            state,
            state_scope,
            dead_letter,
            watermark_idle_ms,
            watermark_eof_flush,
            watermark_event_time,
            outbox,
            transactional,
          })
        } else {
          Err(errors)
        }
      }
      (_, _) => Err(errors)
    }
  } else {
    Err([
      SpecError::{
        path: "$",
        code: "bad-type",
        message: "document must be a JSON object",
      },
    ])
  }
}

///|
/// The CA bundle for an https source: a path, empty when absent. A non-string is
/// refused here rather than coerced — "" would silently mean "no trust".
fn parse_http_ca(
  src : Map[String, Json],
  errors : Array[SpecError],
  path : String,
) -> String? {
  match src.get("ca") {
    None => Some("")
    Some(String(path)) => Some(path)
    Some(_) => {
      errors.push(SpecError::{
        path,
        code: "bad-type",
        message: "ca must be the path to a CA bundle (a string)",
      })
      None
    }
  }
}

///|
/// The optional circuit breaker on an HTTP sink. Both settings travel
/// together: `breaker_failures` is the consecutive-failure threshold and
/// `breaker_cooldown_ms` is how long the open circuit refuses new attempts
/// before one half-open probe. Absent means no breaker (0, 0).
fn parse_http_breaker(
  sk : Map[String, Json],
  errors : Array[SpecError],
  path : String,
) -> (Int32, Int32)? {
  let failures_set = sk.get("breaker_failures") is Some(_)
  let cooldown_set = sk.get("breaker_cooldown_ms") is Some(_)
  if !failures_set && !cooldown_set {
    return Some((0, 0))
  }
  if failures_set != cooldown_set {
    errors.push(SpecError::{
      path,
      code: "missing-field",
      message: "breaker_failures and breaker_cooldown_ms must be set together",
    })
    return None
  }
  let failures = match sk.get("breaker_failures") {
    Some(Number(n)) => {
      let value = n.to_int()
      if value < 1 || value.to_double() != n {
        errors.push(SpecError::{
          path: "\{path}.breaker_failures",
          code: "bad-value",
          message: "breaker_failures must be a positive integer",
        })
        None
      } else {
        Some(value)
      }
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.breaker_failures",
        code: "bad-type",
        message: "breaker_failures must be a number",
      })
      None
    }
    None => None
  }
  let cooldown = match sk.get("breaker_cooldown_ms") {
    Some(Number(n)) => {
      let value = n.to_int()
      if value < 1 || value.to_double() != n {
        errors.push(SpecError::{
          path: "\{path}.breaker_cooldown_ms",
          code: "bad-value",
          message: "breaker_cooldown_ms must be a positive integer",
        })
        None
      } else {
        Some(value)
      }
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.breaker_cooldown_ms",
        code: "bad-type",
        message: "breaker_cooldown_ms must be a number",
      })
      None
    }
    None => None
  }
  match (failures, cooldown) {
    (Some(failures), Some(cooldown)) => Some((failures, cooldown))
    _ => None
  }
}

///|
/// Request headers for an HTTP source: an object of name -> value.
///
/// The guard that matters is injection: a header value carrying CR or LF ends
/// the header block, and whatever follows is read by the peer as a REQUEST of
/// the caller's choosing (response splitting). Those characters are refused
/// outright rather than escaped — an escaped newline is still not a header, and
/// a caller who meant to send one is asking for something this source cannot do.
///
/// The result is sorted by name: a JSON object's iteration order must not leak
/// into the bytes on the wire, or two identical specs would send different
/// requests (the kernel's determinism rule, applied at the edge).
fn parse_http_headers(
  src : Map[String, Json],
  errors : Array[SpecError],
  path : String,
) -> Array[(String, String)]? {
  let obj = match src.get("headers") {
    None => return Some([])
    Some(Object(obj)) => obj
    Some(_) => {
      errors.push(SpecError::{
        path,
        code: "bad-type",
        message: "headers must be an object of name -> value strings",
      })
      return None
    }
  }
  let out : Array[(String, String)] = []
  for name, value in obj {
    let text = match value {
      String(text) => text
      _ => {
        errors.push(SpecError::{
          path: "\{path}.\{name}",
          code: "bad-type",
          message: "header values must be strings",
        })
        continue
      }
    }
    match header_name_problem(name) {
      Some(reason) =>
        errors.push(SpecError::{
          path,
          code: "bad-value",
          message: "header name \{name} \{reason}",
        })
      None =>
        match header_value_problem(text) {
          Some(reason) =>
            errors.push(SpecError::{
              path: "\{path}.\{name}",
              code: "bad-value",
              message: "header value \{reason}",
            })
          None => out.push((name, text))
        }
    }
  }
  // Deterministic order: the wire bytes must be a function of the spec alone,
  // so the JSON object's iteration order must not reach the request.
  //
  // The comparator is written to produce ASCENDING order and the convention is
  // pinned by a test in spec_wbtest ("headers parse, and injection is refused"):
  // measured with this toolchain, `sort_by` puts the pair the comparator calls
  // GREATER first, so "a before b" is expressed as +1 here. If a toolchain ever
  // flips that, the test fails instead of the request bytes silently reversing.
  out.sort_by(fn(a, b) {
    if a.0 == b.0 {
      0
    } else if a.0 < b.0 {
      1
    } else {
      -1
    }
  })
  Some(out)
}

///|
fn header_name_problem(name : String) -> String? {
  if name.length() == 0 {
    return Some("must not be empty")
  }
  for i = 0; i < name.length(); i = i + 1 {
    let ch = name.unsafe_get(i)
    let ok = (ch >= 'a' && ch <= 'z') ||
      (ch >= 'A' && ch <= 'Z') ||
      (ch >= '0' && ch <= '9') ||
      ch == '-' ||
      ch == '_' ||
      ch == '.' ||
      ch == '*'
    if !ok {
      return Some("may only contain letters, digits, '-', '_', '.' and '*'")
    }
  }
  None
}

///|
fn header_value_problem(value : String) -> String? {
  for i = 0; i < value.length(); i = i + 1 {
    let ch = value.unsafe_get(i)
    if ch == '\r' {
      return Some("must not contain a carriage return (header injection)")
    }
    if ch == '\n' {
      return Some("must not contain a newline (header injection)")
    }
    if ch == '\u{0}' {
      return Some("must not contain a NUL byte")
    }
  }
  None
}

///|
/// The HTTP source's optional poll interval: absent or 0 means "one
/// body, then done" — the P1 behavior — and a positive number means
/// "fetch again no sooner than that many milliseconds". Negative values
/// and non-numbers are rejected here, where the operator can still see
/// which key they typed (P30/T109).
fn parse_http_interval(
  src : Map[String, Json],
  errors : Array[SpecError],
) -> Int64? {
  match src.get("interval_ms") {
    None => Some(0L)
    Some(Number(n)) =>
      if n < 0.0 {
        errors.push(SpecError::{
          path: "$.spec.source.interval_ms",
          code: "bad-value",
          message: "interval_ms must not be negative (0 means one-shot)",
        })
        None
      } else {
        Some(n.to_int64())
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "$.spec.source.interval_ms",
        code: "bad-value",
        message: "interval_ms must be a number of milliseconds",
      })
      None
    }
  }
}

///|
fn parse_http_api_nonneg_int(
  obj : Map[String, Json],
  key : String,
  errors : Array[SpecError],
  path : String,
  fallback : Int64,
  positive : Bool,
) -> Int64? {
  match obj.get(key) {
    None => Some(fallback)
    Some(Number(n)) =>
      if n < 0.0 || n != n.to_int64().to_double() || (positive && n <= 0.0) {
        let requirement = if positive {
          "a positive integer"
        } else {
          "a non-negative integer"
        }
        errors.push(SpecError::{
          path,
          code: "bad-value",
          message: "\{key} must be \{requirement}",
        })
        None
      } else {
        Some(n.to_int64())
      }
    Some(_) => {
      errors.push(SpecError::{
        path,
        code: "bad-type",
        message: "\{key} must be a number",
      })
      None
    }
  }
}

///|
fn parse_http_api_auth(
  src : Map[String, Json],
  ca : String,
  errors : Array[SpecError],
  path : String,
) -> (Bool, HttpApiAuthSpec?) {
  let obj = match src.get("auth") {
    None => return (true, None)
    Some(Object(obj)) => obj
    Some(_) => {
      errors.push(SpecError::{
        path,
        code: "bad-type",
        message: "auth must be an object describing the token endpoint",
      })
      return (false, None)
    }
  }
  let before = errors.length()
  reject_unknown_keys(
    path,
    obj,
    [
      "token_url", "method", "headers", "body", "token_field", "expires_in_field",
      "header", "prefix", "refresh_before_ms",
    ],
    errors,
  )
  let token_url = match obj.get("token_url") {
    Some(String(url)) if url.length() > 0 =>
      if (url.has_prefix("http://") && url.length() > 7) ||
        (url.has_prefix("https://") && url.length() > 8) {
        if url.has_prefix("https://") && ca.length() == 0 {
          errors.push(SpecError::{
            path: "\{path}.token_url",
            code: "bad-value",
            message: "https token_url needs ca: the source CA bundle also signs the token endpoint",
          })
        }
        url
      } else {
        errors.push(SpecError::{
          path: "\{path}.token_url",
          code: "bad-value",
          message: "token_url must start with http:// or https://",
        })
        ""
      }
    _ => {
      errors.push(SpecError::{
        path: "\{path}.token_url",
        code: "missing-field",
        message: "auth requires a non-empty token_url",
      })
      ""
    }
  }
  let method = match obj.get("method") {
    None => "POST"
    Some(String(m)) if m == "GET" || m == "POST" => m
    Some(String(_)) => {
      errors.push(SpecError::{
        path: "\{path}.method",
        code: "bad-value",
        message: "auth method must be GET or POST",
      })
      "POST"
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.method",
        code: "bad-type",
        message: "auth method must be a string",
      })
      "POST"
    }
  }
  let body = match obj.get("body") {
    None => ""
    Some(String(b)) => {
      if method == "GET" && b.length() > 0 {
        errors.push(SpecError::{
          path: "\{path}.body",
          code: "bad-value",
          message: "a GET token request must not have a body",
        })
      }
      b
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.body",
        code: "bad-type",
        message: "auth body must be a string",
      })
      ""
    }
  }
  let headers = match parse_http_headers(obj, errors, "\{path}.headers") {
    Some(headers) => headers
    None => []
  }
  let token_field = match obj.get("token_field") {
    None => "access_token"
    Some(String(f)) if f.length() > 0 => f
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.token_field",
        code: "bad-value",
        message: "token_field must be a non-empty string",
      })
      "access_token"
    }
  }
  let expires_in_field = match obj.get("expires_in_field") {
    None => "expires_in"
    Some(String(f)) => f
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.expires_in_field",
        code: "bad-type",
        message: "expires_in_field must be a string (empty means no expiry)",
      })
      "expires_in"
    }
  }
  let header = match obj.get("header") {
    None => "Authorization"
    Some(String(h)) =>
      match header_name_problem(h) {
        Some(reason) => {
          errors.push(SpecError::{
            path: "\{path}.header",
            code: "bad-value",
            message: "auth header name \{h} \{reason}",
          })
          "Authorization"
        }
        None => h
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.header",
        code: "bad-type",
        message: "auth header must be a string",
      })
      "Authorization"
    }
  }
  let prefix = match obj.get("prefix") {
    None => "Bearer "
    Some(String(p)) =>
      match header_value_problem(p) {
        Some(reason) => {
          errors.push(SpecError::{
            path: "\{path}.prefix",
            code: "bad-value",
            message: "auth prefix \{reason}",
          })
          "Bearer "
        }
        None => p
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.prefix",
        code: "bad-type",
        message: "auth prefix must be a string",
      })
      "Bearer "
    }
  }
  let refresh_before_ms = match
    parse_http_api_nonneg_int(
      obj,
      "refresh_before_ms",
      errors,
      "\{path}.refresh_before_ms",
      30000L,
      false,
    ) {
    Some(v) => v
    None => 30000L
  }
  if errors.length() > before {
    return (false, None)
  }
  (
    true,
    Some(HttpApiAuthSpec::{
      token_url,
      method,
      headers,
      body,
      token_field,
      expires_in_field,
      header,
      prefix,
      refresh_before_ms,
    }),
  )
}

///|
fn parse_http_api_response(
  src : Map[String, Json],
  errors : Array[SpecError],
  path : String,
) -> HttpResponseSpec? {
  let obj = match src.get("response") {
    None =>
      return Some(HttpResponseSpec::{
        format: "json",
        items_path: "",
        key_path: "",
        array_fields: [],
        array_number_fields: [],
      })
    Some(Object(obj)) => obj
    Some(_) => {
      errors.push(SpecError::{
        path,
        code: "bad-type",
        message: "response must be an object describing items/format/key/array_fields",
      })
      return None
    }
  }
  let before = errors.length()
  reject_unknown_keys(
    path,
    obj,
    ["format", "items", "key", "array_fields", "array_number_fields"],
    errors,
  )
  let format = match obj.get("format") {
    None => "json"
    Some(String(f)) if f == "json" || f == "lines" => f
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.format",
        code: "bad-value",
        message: "response format must be json or lines",
      })
      "json"
    }
  }
  let items_path = match obj.get("items") {
    None => ""
    Some(String(p)) => p
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.items",
        code: "bad-type",
        message: "response items must be a dot-separated JSON field path",
      })
      ""
    }
  }
  let key_path = match obj.get("key") {
    None => ""
    Some(String(p)) => p
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.key",
        code: "bad-type",
        message: "response key must be a dot-separated JSON field path",
      })
      ""
    }
  }
  let array_fields : Array[String] = match obj.get("array_fields") {
    None => []
    Some(Array(items)) => {
      let fields : Array[String] = []
      if items.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.array_fields",
          code: "bad-value",
          message: "response array_fields must name at least one field",
        })
      }
      for i, item in items {
        match item {
          String(name) if name.length() > 0 =>
            if fields.contains(name) {
              errors.push(SpecError::{
                path: "\{path}.array_fields[\{i}]",
                code: "bad-value",
                message: "duplicate response array field \"\{name}\"",
              })
            } else {
              fields.push(name)
            }
          String(_) =>
            errors.push(SpecError::{
              path: "\{path}.array_fields[\{i}]",
              code: "bad-value",
              message: "response array_fields entries must not be empty",
            })
          _ =>
            errors.push(SpecError::{
              path: "\{path}.array_fields[\{i}]",
              code: "bad-type",
              message: "response array_fields entries must be field-name strings",
            })
        }
      }
      fields
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.array_fields",
        code: "bad-type",
        message: "response array_fields must be an array of field-name strings",
      })
      []
    }
  }
  let array_number_fields : Array[String] = match
    obj.get("array_number_fields") {
    None => []
    Some(Array(items)) => {
      let fields : Array[String] = []
      for i, item in items {
        match item {
          String(name) if name.length() > 0 =>
            if fields.contains(name) {
              errors.push(SpecError::{
                path: "\{path}.array_number_fields[\{i}]",
                code: "bad-value",
                message: "duplicate response number field \"\{name}\"",
              })
            } else {
              fields.push(name)
            }
          String(_) =>
            errors.push(SpecError::{
              path: "\{path}.array_number_fields[\{i}]",
              code: "bad-value",
              message: "response array_number_fields entries must not be empty",
            })
          _ =>
            errors.push(SpecError::{
              path: "\{path}.array_number_fields[\{i}]",
              code: "bad-type",
              message: "response array_number_fields entries must be field-name strings",
            })
        }
      }
      fields
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.array_number_fields",
        code: "bad-type",
        message: "response array_number_fields must be an array of field-name strings",
      })
      []
    }
  }
  for i, name in array_number_fields {
    if !array_fields.contains(name) {
      errors.push(SpecError::{
        path: "\{path}.array_number_fields[\{i}]",
        code: "bad-value",
        message: "response array_number_fields entry \"\{name}\" is not one of response.array_fields",
      })
    }
  }
  if format == "lines" && items_path.length() > 0 {
    errors.push(SpecError::{
      path: "\{path}.items",
      code: "bad-value",
      message: "response items only applies to format=json; lines ignores it",
    })
  }
  if format == "lines" && array_fields.length() > 0 {
    errors.push(SpecError::{
      path: "\{path}.array_fields",
      code: "bad-value",
      message: "response array_fields only applies to format=json; lines ignores it",
    })
  }
  if format == "lines" && array_number_fields.length() > 0 {
    errors.push(SpecError::{
      path: "\{path}.array_number_fields",
      code: "bad-value",
      message: "response array_number_fields only applies to format=json; lines ignores it",
    })
  }
  if errors.length() > before {
    return None
  }
  Some(HttpResponseSpec::{
    format,
    items_path,
    key_path,
    array_fields,
    array_number_fields,
  })
}

///|
fn parse_http_api_pagination(
  src : Map[String, Json],
  errors : Array[SpecError],
  path : String,
) -> HttpPaginationSpec? {
  let obj = match src.get("pagination") {
    None =>
      return Some(HttpPaginationSpec::{
        mode: "none",
        start: 0L,
        size: 0L,
        next_path: "",
        initial_cursor: "",
        max_pages: 1000L,
      })
    Some(Object(obj)) => obj
    Some(_) => {
      errors.push(SpecError::{
        path,
        code: "bad-type",
        message: "pagination must be an object",
      })
      return None
    }
  }
  let before = errors.length()
  reject_unknown_keys(
    path,
    obj,
    ["mode", "start", "size", "next", "initial_cursor", "max_pages"],
    errors,
  )
  let mode = match obj.get("mode") {
    None => "none"
    Some(String(m)) if m == "none" ||
      m == "page" ||
      m == "offset" ||
      m == "cursor" => m
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.mode",
        code: "bad-value",
        message: "pagination mode must be none/page/offset/cursor",
      })
      "none"
    }
  }
  let fallback_start = if mode == "page" { 1L } else { 0L }
  let start = match
    parse_http_api_nonneg_int(
      obj,
      "start",
      errors,
      "\{path}.start",
      fallback_start,
      false,
    ) {
    Some(v) => v
    None => fallback_start
  }
  let size = match
    parse_http_api_nonneg_int(obj, "size", errors, "\{path}.size", 0L, false) {
    Some(v) => v
    None => 0L
  }
  let next_path = match obj.get("next") {
    None => ""
    Some(String(p)) => p
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.next",
        code: "bad-type",
        message: "pagination next must be a JSON field path",
      })
      ""
    }
  }
  let initial_cursor = match obj.get("initial_cursor") {
    None => ""
    Some(String(c)) => c
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.initial_cursor",
        code: "bad-type",
        message: "pagination initial_cursor must be a string",
      })
      ""
    }
  }
  let max_pages = match
    parse_http_api_nonneg_int(
      obj,
      "max_pages",
      errors,
      "\{path}.max_pages",
      1000L,
      true,
    ) {
    Some(v) => v
    None => 1000L
  }
  if mode == "cursor" && next_path.length() == 0 {
    errors.push(SpecError::{
      path: "\{path}.next",
      code: "missing-field",
      message: "cursor pagination requires next (the response field holding the next token)",
    })
  }
  if (mode == "page" || mode == "offset") && size <= 0L {
    errors.push(SpecError::{
      path: "\{path}.size",
      code: "missing-field",
      message: "page/offset pagination requires a positive size (the request page size)",
    })
  }
  if errors.length() > before {
    return None
  }
  Some(HttpPaginationSpec::{
    mode,
    start,
    size,
    next_path,
    initial_cursor,
    max_pages,
  })
}

///|
fn parse_http_api_spec(
  src : Map[String, Json],
  url : String,
  errors : Array[SpecError],
  path : String,
) -> HttpApiSpec? {
  let before = errors.length()
  let ok_scheme = (url.has_prefix("http://") && url.length() > 7) ||
    (url.has_prefix("https://") && url.length() > 8)
  if !ok_scheme {
    errors.push(SpecError::{
      path: "\{path}.url",
      code: "bad-value",
      message: "url must start with http:// or https://",
    })
    return None
  }
  if src.get("cursor") is Some(_) {
    errors.push(SpecError::{
      path: "\{path}.cursor",
      code: "bad-value",
      message: "http_api uses pagination instead of source.cursor; remove cursor or use the legacy http source",
    })
  }
  let ca = match parse_http_ca(src, errors, "\{path}.ca") {
    Some(ca) => ca
    None => ""
  }
  if url.has_prefix("https://") && ca.length() == 0 {
    errors.push(SpecError::{
      path: "\{path}.ca",
      code: "bad-value",
      message: "https sources need ca: the path to the CA bundle that signs the server",
    })
  }
  let method = match src.get("method") {
    None => "GET"
    Some(String(m)) if m == "GET" || m == "POST" => m
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.method",
        code: "bad-value",
        message: "method must be GET or POST",
      })
      "GET"
    }
  }
  let body = match src.get("body") {
    None => ""
    Some(String(b)) => {
      if method == "GET" && b.length() > 0 {
        errors.push(SpecError::{
          path: "\{path}.body",
          code: "bad-value",
          message: "a GET source must not have a body",
        })
      }
      b
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.body",
        code: "bad-type",
        message: "body must be a string",
      })
      ""
    }
  }
  let headers = match parse_http_headers(src, errors, "\{path}.headers") {
    Some(headers) => headers
    None => []
  }
  let interval_ms = match
    parse_http_api_nonneg_int(
      src,
      "interval_ms",
      errors,
      "\{path}.interval_ms",
      0L,
      false,
    ) {
    Some(v) => v
    None => 0L
  }
  let min_request_interval_ms = match
    parse_http_api_nonneg_int(
      src,
      "min_request_interval_ms",
      errors,
      "\{path}.min_request_interval_ms",
      0L,
      false,
    ) {
    Some(v) => v
    None => 0L
  }
  let auth = match parse_http_api_auth(src, ca, errors, "\{path}.auth") {
    (true, auth) => auth
    (false, _) => return None
  }
  let response = match
    parse_http_api_response(src, errors, "\{path}.response") {
    Some(response) => response
    None => return None
  }
  let pagination = match
    parse_http_api_pagination(src, errors, "\{path}.pagination") {
    Some(pagination) => pagination
    None => return None
  }
  if pagination.mode == "cursor" && response.format != "json" {
    errors.push(SpecError::{
      path: "\{path}.pagination.mode",
      code: "bad-value",
      message: "cursor pagination requires response.format=json (a next cursor needs a JSON response field)",
    })
  }
  if errors.length() > before {
    return None
  }
  Some(HttpApiSpec::{
    url,
    method,
    headers,
    body,
    interval_ms,
    ca,
    auth,
    response,
    pagination,
    min_request_interval_ms,
  })
}

///|
/// The optional `state` object: `{"topic": "...", "scope": "..."}`. The state topic must
/// be a valid topic name and must differ from the pipeline's data topic —
/// a state log that is also the data log is a ring, and a ring in a log is
/// how a pipeline ends up reading its own output (P30/T114).
fn parse_state(
  body : Map[String, Json],
  topic : TopicSpec,
  errors : Array[SpecError],
) -> String? {
  match body.get("state") {
    None => None
    Some(Object(st)) => {
      reject_unknown_keys("$.spec.state", st, ["topic", "scope"], errors)
      match st.get("topic") {
        Some(String(name)) =>
          if !valid_topic_name(name) {
            errors.push(SpecError::{
              path: "$.spec.state.topic",
              code: "bad-value",
              message: "state topic must be a valid topic name",
            })
            None
          } else if name == topic.name {
            errors.push(SpecError::{
              path: "$.spec.state.topic",
              code: "bad-value",
              message: "state topic must differ from the data topic (\{name})",
            })
            None
          } else {
            Some(name)
          }
        Some(_) => {
          errors.push(SpecError::{
            path: "$.spec.state.topic",
            code: "bad-type",
            message: "state topic must be a string",
          })
          None
        }
        None => {
          errors.push(SpecError::{
            path: "$.spec.state.topic",
            code: "missing-field",
            message: "state requires a topic name",
          })
          None
        }
      }
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "$.spec.state",
        code: "bad-type",
        message: "state must be an object ({\"topic\": \"...\"})",
      })
      None
    }
  }
}

///|
/// The optional state scope: the first component of each stateful node's
/// namespace. It defaults to the pipeline name; two pipelines that declare the
/// same scope and share a state topic can deliberately read and write the same
/// operator state (the SDF word-probe shape). Absent = per-pipeline isolation.
fn parse_state_scope(
  body : Map[String, Json],
  errors : Array[SpecError],
) -> String? {
  match body.get("state") {
    Some(Object(st)) =>
      match st.get("scope") {
        None => None
        Some(String(scope)) =>
          if valid_topic_name(scope) {
            Some(scope)
          } else {
            errors.push(SpecError::{
              path: "$.spec.state.scope",
              code: "bad-value",
              message: "state scope must be 1..128 of [a-z0-9._-] (ASCII)",
            })
            None
          }
        Some(_) => {
          errors.push(SpecError::{
            path: "$.spec.state.scope",
            code: "bad-type",
            message: "state scope must be a string",
          })
          None
        }
      }
    _ => None
  }
}

///|
/// Parses one source object (the primary `source` and each named extra
/// `sources.<name>`). Kept as one rule so a source accepted for `source` is
/// accepted for a join input too.
fn parse_source_object(
  src : Map[String, Json],
  path : String,
  errors : Array[SpecError],
) -> SourceSpec? {
  reject_unknown_keys(
    "\{path}",
    src,
    [
      "type", "path", "url", "interval_ms", "name", "from", "group", "headers", "ca",
      "cursor", "method", "body", "auth", "response", "pagination", "min_request_interval_ms",
      "send",
    ],
    errors,
  )
  let is_http_api = src.get("type") is Some(String("http_api"))
  if !is_http_api {
    for
      key in [
        "method", "body", "auth", "response", "pagination", "min_request_interval_ms",
      ] {
      if src.get(key) is Some(_) {
        errors.push(SpecError::{
          path: "\{path}.\{key}",
          code: "bad-value",
          message: "only http_api sources use the http_api field '\{key}'",
        })
      }
    }
  }
  if !(src.get("type") is Some(String("ws"))) && src.get("send") is Some(_) {
    errors.push(SpecError::{
      path: "\{path}.send",
      code: "bad-value",
      message: "only ws sources use the send field",
    })
  }
  match (src.get("type"), src.get("path"), src.get("url")) {
    (Some(String("file")), Some(String(path)), _) =>
      if path.length() == 0 {
        errors.push(SpecError::{
          path: "\{path}.path",
          code: "bad-value",
          message: "path must not be empty",
        })
        None
      } else {
        Some(FileSource(path))
      }
    (Some(String("http")), _, Some(String(url))) => {
      let ok_scheme = (url.has_prefix("http://") && url.length() > 7) ||
        (url.has_prefix("https://") && url.length() > 8)
      if !ok_scheme {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "url must start with http:// or https://",
        })
        None
      } else {
        let is_https = url.has_prefix("https://")
        match
          (
            parse_http_interval(src, errors),
            parse_http_headers(src, errors, "\{path}.headers"),
            parse_http_ca(src, errors, "\{path}.ca"),
          ) {
          (Some(interval), Some(headers), Some(ca)) =>
            // https without a trust anchor is refused HERE, where the
            // operator can still see which key they typed — not later as an
            // OpenSSL sentence from a handshake nobody can read. (The shim
            // verifies with no anchors, so it would fail anyway; a named
            // refusal is the same outcome with a usable cause.)
            if is_https && ca.length() == 0 {
              errors.push(SpecError::{
                path: "\{path}.ca",
                code: "bad-value",
                message: "https sources need ca: the path to the CA bundle that signs the server",
              })
              None
            } else {
              Some(HttpSource(url, interval, headers, ca))
            }
          _ => None
        }
      }
    }
    (Some(String("http")), _, _) => {
      errors.push(SpecError::{
        path: "\{path}.url",
        code: "missing-field",
        message: "http sources require a url",
      })
      None
    }
    (Some(String("http_api")), _, Some(String(url))) =>
      match parse_http_api_spec(src, url, errors, path) {
        Some(api) => Some(HttpApiSource(api))
        None => None
      }
    (Some(String("http_api")), _, _) => {
      errors.push(SpecError::{
        path: "\{path}.url",
        code: "missing-field",
        message: "http_api sources require a url",
      })
      None
    }
    (Some(String("stdin")), _, _) => Some(StdinSource)
    (Some(String("topic")), _, _) =>
      match (src.get("name"), src.get("from")) {
        (Some(String(name)), from) =>
          if !valid_topic_name(name) {
            errors.push(SpecError::{
              path: "\{path}.name",
              code: "bad-name",
              message: "must be 1..128 of [a-z0-9._-] (ASCII)",
            })
            None
          } else {
            match normalize_topic_from(from, errors) {
              Some(from) => Some(TopicSource(name, from))
              None => None
            }
          }
        (_, _) => {
          errors.push(SpecError::{
            path: "\{path}.name",
            code: "missing-field",
            message: "topic sources require a name (the topic to read)",
          })
          None
        }
      }
    (Some(String("group")), _, _) =>
      match (src.get("name"), src.get("group")) {
        (Some(String(name)), Some(String(group))) =>
          if !valid_topic_name(name) {
            errors.push(SpecError::{
              path: "\{path}.name",
              code: "bad-name",
              message: "must be 1..128 of [a-z0-9._-] (ASCII)",
            })
            None
          } else if !valid_topic_name(group) {
            errors.push(SpecError::{
              path: "\{path}.group",
              code: "bad-name",
              message: "must be 1..128 of [a-z0-9._-] (ASCII)",
            })
            None
          } else {
            Some(GroupSource(name, group))
          }
        (_, _) => {
          errors.push(SpecError::{
            path: "\{path}",
            code: "missing-field",
            message: "group sources require a name (the topic) and a group",
          })
          None
        }
      }
    (Some(String("ws")), _, Some(String(url))) =>
      if !ws_url_ok(url) {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "ws urls look like ws://host[:port]/path or wss://... with ca",
        })
        None
      } else {
        let is_tls = url.has_prefix("wss://")
        let send_ok = match src.get("send") {
          None | Some(String(_)) => true
          Some(_) => false
        }
        if !send_ok {
          errors.push(SpecError::{
            path: "\{path}.send",
            code: "bad-type",
            message: "ws send must be a string",
          })
        }
        match
          (
            parse_http_headers(src, errors, "\{path}.headers"),
            parse_http_ca(src, errors, "\{path}.ca"),
            send_ok,
          ) {
          (Some(headers), Some(ca), true) =>
            if !ws_headers_ok(headers) {
              errors.push(SpecError::{
                path: "\{path}.headers",
                code: "bad-value",
                message: "ws handshake headers host/upgrade/connection/sec-websocket-* are managed by the connector",
              })
              None
            } else if is_tls && ca.length() == 0 {
              errors.push(SpecError::{
                path: "\{path}.ca",
                code: "bad-value",
                message: "wss sources need ca: the path to the CA bundle that signs the server",
              })
              None
            } else if !is_tls && ca.length() > 0 {
              errors.push(SpecError::{
                path: "\{path}.ca",
                code: "bad-value",
                message: "ca is only valid for wss:// websocket URLs",
              })
              None
            } else {
              let send = match src.get("send") {
                Some(String(text)) => Some(text)
                _ => None
              }
              Some(WsSource(WsSourceSpec::{ url, headers, ca, send, }))
            }
          _ => None
        }
      }
    (Some(String("ws")), _, _) => {
      errors.push(SpecError::{
        path: "\{path}.url",
        code: "missing-field",
        message: "ws sources require a url",
      })
      None
    }
    (Some(String("mqtt")), _, Some(String(url))) =>
      if mqtt_url_ok(url) {
        Some(MqttSource(url))
      } else {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "mqtt urls look like mqtt://[user:pass@]host[:port]/topic or mqtts://... with ?ca=...",
        })
        None
      }
    (Some(String("mqtt")), _, _) => {
      errors.push(SpecError::{
        path: "\{path}.url",
        code: "missing-field",
        message: "mqtt sources require a url",
      })
      None
    }
    (Some(String("kafka")), _, Some(String(url))) =>
      if kafka_url_has_param(url, "transactional") ||
        kafka_url_has_param(url, "transactional_id") {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "kafka ?transactional= and ?transactional_id= are only valid for a sink, not a source",
        })
        None
      } else if kafka_url_ok(url) {
        Some(KafkaSource(url))
      } else {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "kafka urls look like kafka://host:port/topic[?partition=N|?partitions=0,1,2&from=earliest|latest|<offset>&acks=0|1|all&isolation=read_committed|read_uncommitted] or kafkas://... with ?ca=... (optional ?sasl=plain with userinfo; ?group=NAME for consumer groups)",
        })
        None
      }
    (Some(String("kafka")), _, _) => {
      errors.push(SpecError::{
        path: "\{path}.url",
        code: "missing-field",
        message: "kafka sources require a url",
      })
      None
    }
    (Some(String(other)), _, _) => {
      errors.push(SpecError::{
        path: "\{path}.type",
        code: "bad-value",
        message: "unknown source type \"\{other}\" (supported: file, http, http_api, ws, stdin, mqtt, kafka, topic, group)",
      })
      None
    }
    (_, _, _) => {
      errors.push(SpecError::{
        path: "\{path}",
        code: "bad-type",
        message: "type must be one of file/http/http_api/ws/stdin/mqtt/kafka/topic/group with its required fields",
      })
      None
    }
  }
}

///|

///|
/// Parses one sink object (the structured `sink` or one element of `sinks`).
fn parse_sink_object(
  sk : Map[String, Json],
  path : String,
  errors : Array[SpecError],
) -> SinkSpec? {
  reject_unknown_keys(
    "\{path}",
    sk,
    [
      "type", "url", "name", "headers", "ca", "breaker_failures", "breaker_cooldown_ms",
      "path", "frame", "policy", "ledger_topic", "env", "tenant", "pipeline",
    ],
    errors,
  )
  if !(sk.get("type") is Some(String("result-projection"))) {
    for key in ["policy", "ledger_topic", "env", "tenant", "pipeline"] {
      if sk.get(key) is Some(_) {
        errors.push(SpecError::{
          path: "\{path}.\{key}",
          code: "bad-value",
          message: "only result-projection sinks use the \{key} field",
        })
      }
    }
  }
  if !(sk.get("type") is Some(String("ws"))) && sk.get("frame") is Some(_) {
    errors.push(SpecError::{
      path: "\{path}.frame",
      code: "bad-value",
      message: "only ws sinks use the frame field",
    })
  }
  if !(sk.get("type") is Some(String("file"))) && sk.get("path") is Some(_) {
    errors.push(SpecError::{
      path: "\{path}.path",
      code: "bad-value",
      message: "only file sinks use the path field",
    })
  }
  match (sk.get("type"), sk.get("url")) {
    (Some(String("stdout")), _) => Some(StdoutSink)
    (Some(String("file")), _) =>
      match sk.get("path") {
        Some(String(path)) if path.length() > 0 => Some(FileSink(path))
        Some(String(_)) => {
          errors.push(SpecError::{
            path: "\{path}.path",
            code: "bad-value",
            message: "file sink path must be non-empty",
          })
          None
        }
        Some(_) => {
          errors.push(SpecError::{
            path: "\{path}.path",
            code: "bad-type",
            message: "file sink path must be a string",
          })
          None
        }
        None => {
          errors.push(SpecError::{
            path: "\{path}.path",
            code: "missing-field",
            message: "file sinks require a path",
          })
          None
        }
      }
    (Some(String("topic")), _) =>
      match sk.get("name") {
        Some(String(name)) =>
          if valid_topic_name(name) {
            Some(TopicSink(name))
          } else {
            errors.push(SpecError::{
              path: "\{path}.name",
              code: "bad-name",
              message: "must be 1..128 of [a-z0-9._-] (ASCII)",
            })
            None
          }
        _ => {
          errors.push(SpecError::{
            path: "\{path}.name",
            code: "missing-field",
            message: "topic sinks require a name (the topic to write)",
          })
          None
        }
      }
    (Some(String("http")), Some(String(url))) => {
      let ok_scheme = (url.has_prefix("http://") && url.length() > 7) ||
        (url.has_prefix("https://") && url.length() > 8)
      if !ok_scheme {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "url must start with http:// or https://",
        })
        None
      } else {
        match
          (
            parse_http_headers(sk, errors, "\{path}.headers"),
            parse_http_ca(sk, errors, "\{path}.ca"),
            parse_http_breaker(sk, errors, path),
          ) {
          (
            Some(headers),
            Some(ca),
            Some((breaker_failures, breaker_cooldown_ms)),
          ) =>
            // the alarm path is a webhook, and a webhook is https with an
            // auth header — same refusal as the source when the anchor is
            // missing, named where the operator typed it
            if url.has_prefix("https://") && ca.length() == 0 {
              errors.push(SpecError::{
                path: "\{path}.ca",
                code: "bad-value",
                message: "https sinks need ca: the path to the CA bundle that signs the server",
              })
              None
            } else {
              Some(
                HttpSink(
                  url, headers, ca, breaker_failures, breaker_cooldown_ms,
                ),
              )
            }
          _ => None
        }
      }
    }
    (Some(String("http")), _) => {
      errors.push(SpecError::{
        path: "\{path}.url",
        code: "missing-field",
        message: "http sinks require a url",
      })
      None
    }
    (Some(String("ws")), Some(String(url))) =>
      if !ws_url_ok(url) {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "ws urls look like ws://host[:port]/path or wss://... with ca",
        })
        None
      } else {
        let is_tls = url.has_prefix("wss://")
        let frame_ok = match sk.get("frame") {
          None => true
          Some(String("binary")) | Some(String("text")) => true
          _ => false
        }
        if !frame_ok {
          errors.push(SpecError::{
            path: "\{path}.frame",
            code: "bad-value",
            message: "ws frame must be binary or text",
          })
        }
        match
          (
            parse_http_headers(sk, errors, "\{path}.headers"),
            parse_http_ca(sk, errors, "\{path}.ca"),
            frame_ok,
          ) {
          (Some(headers), Some(ca), true) =>
            if !ws_headers_ok(headers) {
              errors.push(SpecError::{
                path: "\{path}.headers",
                code: "bad-value",
                message: "ws handshake headers host/upgrade/connection/sec-websocket-* are managed by the connector",
              })
              None
            } else if is_tls && ca.length() == 0 {
              errors.push(SpecError::{
                path: "\{path}.ca",
                code: "bad-value",
                message: "wss sinks need ca: the path to the CA bundle that signs the server",
              })
              None
            } else if !is_tls && ca.length() > 0 {
              errors.push(SpecError::{
                path: "\{path}.ca",
                code: "bad-value",
                message: "ca is only valid for wss:// websocket URLs",
              })
              None
            } else {
              let frame = match sk.get("frame") {
                Some(String(frame)) => frame
                _ => "binary"
              }
              Some(WsSink(WsSinkSpec::{ url, headers, ca, frame, }))
            }
          _ => None
        }
      }
    (Some(String("ws")), _) => {
      errors.push(SpecError::{
        path: "\{path}.url",
        code: "missing-field",
        message: "ws sinks require a url",
      })
      None
    }
    (Some(String("mqtt")), Some(String(url))) =>
      if mqtt_url_ok(url) {
        Some(MqttSink(url))
      } else {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "mqtt urls look like mqtt://[user:pass@]host[:port]/topic or mqtts://... with ?ca=...",
        })
        None
      }
    (Some(String("mqtt")), _) => {
      errors.push(SpecError::{
        path: "\{path}.url",
        code: "missing-field",
        message: "mqtt sinks require a url",
      })
      None
    }
    (Some(String("kafka")), Some(String(url))) =>
      if kafka_url_ok(url) && kafka_url_has_param(url, "partitions") {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "kafka ?partitions= is only valid for a source, not a sink",
        })
        None
      } else if kafka_url_has_param(url, "isolation") {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "kafka ?isolation= is only valid for a source, not a sink",
        })
        None
      } else if kafka_url_ok(url) {
        Some(KafkaSink(url))
      } else {
        errors.push(SpecError::{
          path: "\{path}.url",
          code: "bad-value",
          message: "kafka urls look like kafka://host:port/topic[?partition=N&from=earliest|latest|<offset>&acks=0|1|all&transactional=true&transactional_id=ID] or kafkas://... with ?ca=... (optional ?sasl=plain with userinfo; ?group=NAME for consumer groups)",
        })
        None
      }
    (Some(String("kafka")), _) => {
      errors.push(SpecError::{
        path: "\{path}.url",
        code: "missing-field",
        message: "kafka sinks require a url",
      })
      None
    }
    (Some(String("result-projection")), _) =>
      match @result.parse_result_projection_sink(sk, path) {
        Ok(projection) => {
          let mut valid = true
          match projection.ledger_topic {
            Some(name) =>
              if !valid_topic_name(name) {
                errors.push(SpecError::{
                  path: "\{path}.ledger_topic",
                  code: "bad-name",
                  message: "must be 1..128 of [a-z0-9._-] (ASCII)",
                })
                valid = false
              }
            None => ()
          }
          if valid {
            Some(ResultProjection(projection))
          } else {
            None
          }
        }
        Err(issues) => {
          for iss in issues {
            errors.push(SpecError::{
              path: iss.path,
              code: iss.code,
              message: iss.message,
            })
          }
          None
        }
      }
    (Some(String(other)), _) => {
      errors.push(SpecError::{
        path: "\{path}.type",
        code: "bad-value",
        message: "unknown sink type \"\{other}\" (supported: stdout, file, http, ws, mqtt, kafka, topic, result-projection)",
      })
      None
    }
    (_, _) => {
      errors.push(SpecError::{
        path: "\{path}",
        code: "bad-type",
        message: "type must be one of stdout/file/http/ws/mqtt/kafka/topic/result-projection with its required fields",
      })
      None
    }
  }
}

///|

///|
/// Parses a source's optional `cursor` object. The source type decides which
/// modes are meaningful; anything unsupported is refused by name here (at
/// apply time, not when the first scheduled run discovers it). An HTTP source
/// that uses `{cursor}` without declaring the cursor rule is also refused.
fn parse_source_cursor(
  src : Map[String, Json],
  path : String,
  errors : Array[SpecError],
) -> CursorSpec? {
  let typ = match src.get("type") {
    Some(String(t)) => t
    _ => ""
  }
  let url_has = match src.get("url") {
    Some(String(url)) => url.find("{cursor}") is Some(_)
    _ => false
  }
  let header_has = match src.get("headers") {
    Some(Object(headers)) => {
      let mut found = false
      for _, value in headers {
        match value {
          String(v) => if v.find("{cursor}") is Some(_) { found = true }
          _ => ()
        }
      }
      found
    }
    _ => false
  }
  let has_placeholder = url_has || header_has
  match src.get("cursor") {
    None => {
      if has_placeholder {
        errors.push(SpecError::{
          path: "\{path}.cursor",
          code: "missing-field",
          message: "{cursor} placeholder used in url/headers, but no cursor rule is declared",
        })
      }
      None
    }
    Some(Object(m)) =>
      match typ {
        "http" => {
          reject_unknown_keys(
            "\{path}.cursor",
            m,
            ["mode", "field", "initial"],
            errors,
          )
          let mode = match m.get("mode") {
            None => "field"
            Some(String("field")) => "field"
            Some(String(other)) => {
              errors.push(SpecError::{
                path: "\{path}.cursor.mode",
                code: "bad-value",
                message: "http cursor mode \"\{other}\" is not supported (supported: field)",
              })
              return None
            }
            Some(_) => {
              errors.push(SpecError::{
                path: "\{path}.cursor.mode",
                code: "bad-type",
                message: "mode must be a string",
              })
              return None
            }
          }
          let field = match m.get("field") {
            Some(String(f)) if f.length() > 0 => f
            Some(String(_)) => {
              errors.push(SpecError::{
                path: "\{path}.cursor.field",
                code: "bad-value",
                message: "field must not be empty",
              })
              return None
            }
            _ => {
              errors.push(SpecError::{
                path: "\{path}.cursor.field",
                code: "missing-field",
                message: "http cursor requires field (the record field whose max advances the cursor)",
              })
              return None
            }
          }
          let initial = match m.get("initial") {
            None => ""
            Some(String(v)) => v
            Some(_) => {
              errors.push(SpecError::{
                path: "\{path}.cursor.initial",
                code: "bad-type",
                message: "initial must be a string",
              })
              return None
            }
          }
          if !has_placeholder {
            errors.push(SpecError::{
              path: "\{path}.cursor",
              code: "bad-value",
              message: "cursor rule declared but neither url nor headers contain the {cursor} placeholder",
            })
            return None
          }
          Some(CursorSpec::{ mode, field, initial, on_rotate: "", })
        }
        "file" => {
          reject_unknown_keys(
            "\{path}.cursor",
            m,
            ["mode", "on_rotate"],
            errors,
          )
          let mode = match m.get("mode") {
            None => "offset"
            Some(String("offset")) => "offset"
            Some(String(other)) => {
              errors.push(SpecError::{
                path: "\{path}.cursor.mode",
                code: "bad-value",
                message: "file cursor mode \"\{other}\" is not supported (supported: offset)",
              })
              return None
            }
            Some(_) => {
              errors.push(SpecError::{
                path: "\{path}.cursor.mode",
                code: "bad-type",
                message: "mode must be a string",
              })
              return None
            }
          }
          let on_rotate = match m.get("on_rotate") {
            None => "refuse"
            Some(String("refuse")) => "refuse"
            Some(String("restart")) => "restart"
            Some(String(other)) => {
              errors.push(SpecError::{
                path: "\{path}.cursor.on_rotate",
                code: "bad-value",
                message: "on_rotate must be refuse or restart (got \"\{other}\")",
              })
              return None
            }
            Some(_) => {
              errors.push(SpecError::{
                path: "\{path}.cursor.on_rotate",
                code: "bad-type",
                message: "on_rotate must be a string",
              })
              return None
            }
          }
          Some(CursorSpec::{ mode, field: "", initial: "", on_rotate, })
        }
        _ => {
          errors.push(SpecError::{
            path: "\{path}.cursor",
            code: "bad-value",
            message: "cursor is not supported for \{typ} sources",
          })
          None
        }
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "\{path}.cursor",
        code: "bad-type",
        message: "cursor must be an object",
      })
      None
    }
  }
}

///|
fn parse_body(
  body : Map[String, Json],
  errors : Array[SpecError],
) -> (
  SourceSpec,
  Array[(String, SourceSpec)],
  Array[(String, CursorSpec)],
  Array[TransformSpec],
  TopicSpec,
  SinkSpec,
  Array[SinkSpec],
  String?,
  String?,
  String?,
  Int64?,
  Bool,
  WatermarkEventTime?,
  Bool,
  Bool,
)? {
  let watermark_idle_ms : Int64? = match body.get("watermark") {
    None => None
    Some(Object(w)) => {
      reject_unknown_keys(
        "$.spec.watermark",
        w,
        ["idle_ms", "eof_flush", "event_time"],
        errors,
      )
      let idle = match w.get("idle_ms") {
        None => None
        Some(Number(n, ..)) => {
          let i = n.to_int64()
          if i <= 0L || i.to_double() != n {
            errors.push(SpecError::{
              path: "$.spec.watermark.idle_ms",
              code: "bad-value",
              message: "idle_ms must be a positive integer",
            })
            None
          } else {
            Some(i)
          }
        }
        Some(_) => {
          errors.push(SpecError::{
            path: "$.spec.watermark.idle_ms",
            code: "bad-type",
            message: "idle_ms must be a number",
          })
          None
        }
      }
      idle
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "$.spec.watermark",
        code: "bad-type",
        message: "must be an object {\"idle_ms\": <positive integer>, \"eof_flush\": <bool>}",
      })
      None
    }
  }
  let watermark_eof_flush : Bool = match body.get("watermark") {
    Some(Object(w)) =>
      match w.get("eof_flush") {
        None => false
        Some(True) => true
        Some(False) => false
        Some(_) => {
          errors.push(SpecError::{
            path: "$.spec.watermark.eof_flush",
            code: "bad-type",
            message: "eof_flush must be a boolean",
          })
          false
        }
      }
    _ => false
  }
  let watermark_event_time : WatermarkEventTime? = match body.get("watermark") {
    Some(Object(w)) =>
      match w.get("event_time") {
        None => None
        Some(Object(et)) => {
          reject_unknown_keys(
            "$.spec.watermark.event_time",
            et,
            ["field", "format", "max_out_of_orderness_ms"],
            errors,
          )
          let field_ok : String? = match et.get("field") {
            Some(String(text)) =>
              if text.length() == 0 {
                errors.push(SpecError::{
                  path: "$.spec.watermark.event_time.field",
                  code: "bad-value",
                  message: "event_time.field must not be empty",
                })
                None
              } else {
                Some(text)
              }
            Some(_) => {
              errors.push(SpecError::{
                path: "$.spec.watermark.event_time.field",
                code: "bad-type",
                message: "event_time.field must be a string",
              })
              None
            }
            None => {
              errors.push(SpecError::{
                path: "$.spec.watermark.event_time.field",
                code: "missing-field",
                message: "event_time requires a top-level JSON field name",
              })
              None
            }
          }
          let format_ok : String? = match et.get("format") {
            Some(String("epoch_ms")) => Some("epoch_ms")
            Some(String("iso8601")) => Some("iso8601")
            Some(String(other)) => {
              errors.push(SpecError::{
                path: "$.spec.watermark.event_time.format",
                code: "bad-value",
                message: "event_time.format must be epoch_ms or iso8601 (got '\{other}')",
              })
              None
            }
            Some(_) => {
              errors.push(SpecError::{
                path: "$.spec.watermark.event_time.format",
                code: "bad-type",
                message: "event_time.format must be a string",
              })
              None
            }
            None => {
              errors.push(SpecError::{
                path: "$.spec.watermark.event_time.format",
                code: "missing-field",
                message: "event_time requires format epoch_ms or iso8601",
              })
              None
            }
          }
          let max_ooo_ok : Int64? = match et.get("max_out_of_orderness_ms") {
            Some(Number(n, ..)) => {
              let i = n.to_int64()
              if n < 0.0 || n > 9007199254740991.0 || i.to_double() != n {
                errors.push(SpecError::{
                  path: "$.spec.watermark.event_time.max_out_of_orderness_ms",
                  code: "bad-value",
                  message: "max_out_of_orderness_ms must be a non-negative safe integer",
                })
                None
              } else {
                Some(i)
              }
            }
            Some(_) => {
              errors.push(SpecError::{
                path: "$.spec.watermark.event_time.max_out_of_orderness_ms",
                code: "bad-type",
                message: "max_out_of_orderness_ms must be a number",
              })
              None
            }
            None => {
              errors.push(SpecError::{
                path: "$.spec.watermark.event_time.max_out_of_orderness_ms",
                code: "missing-field",
                message: "event_time requires max_out_of_orderness_ms",
              })
              None
            }
          }
          match (field_ok, format_ok, max_ooo_ok) {
            (Some(field), Some(format), Some(max_ooo)) =>
              Some(WatermarkEventTime::{
                field,
                format,
                max_out_of_orderness_ms: max_ooo,
              })
            _ => None
          }
        }
        Some(_) => {
          errors.push(SpecError::{
            path: "$.spec.watermark.event_time",
            code: "bad-type",
            message: "event_time must be an object {field, format, max_out_of_orderness_ms}",
          })
          None
        }
      }
    _ => None
  }
  match body.get("watermark") {
    Some(Object(w)) =>
      if watermark_idle_ms is None &&
        !watermark_eof_flush &&
        !w.contains("idle_ms") &&
        !w.contains("event_time") {
        // A watermark object with neither key is a typo, not a policy.
        errors.push(SpecError::{
          path: "$.spec.watermark",
          code: "missing-field",
          message: "watermark requires idle_ms, eof_flush:true, or event_time",
        })
      }
    _ => ()
  }
  let (outbox, transactional) : (Bool, Bool) = match body.get("delivery") {
    None => (false, false)
    Some(Object(d)) => {
      reject_unknown_keys(
        "$.spec.delivery",
        d,
        ["outbox", "transactional"],
        errors,
      )
      let outbox = match d.get("outbox") {
        None => false
        Some(True) => true
        Some(False) => false
        Some(_) => {
          errors.push(SpecError::{
            path: "$.spec.delivery.outbox",
            code: "bad-type",
            message: "outbox must be a boolean",
          })
          false
        }
      }
      let transactional = match d.get("transactional") {
        None => false
        Some(True) => true
        Some(False) => false
        Some(_) => {
          errors.push(SpecError::{
            path: "$.spec.delivery.transactional",
            code: "bad-type",
            message: "transactional must be a boolean",
          })
          false
        }
      }
      (outbox, transactional)
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "$.spec.delivery",
        code: "bad-type",
        message: "must be an object {\"outbox\": <bool>, \"transactional\": <bool>}",
      })
      (false, false)
    }
  }
  // source
  let source : SourceSpec? = match body.get("source") {
    Some(Object(src)) => parse_source_object(src, "$.spec.source", errors)
    _ => {
      errors.push(SpecError::{
        path: "$.spec.source",
        code: "missing-field",
        message: "required object",
      })
      None
    }
  }
  let cursors : Array[(String, CursorSpec)] = []
  match body.get("source") {
    Some(Object(src)) =>
      match parse_source_cursor(src, "$.spec.source", errors) {
        Some(c) => cursors.push(("source", c))
        None => ()
      }
    _ => ()
  }
  // named extra sources for join inputs (optional); the primary source is
  // still `source`. Names are the join's `right` handle, so they must be
  // unique and non-empty; a duplicate would make one source unreachable.
  let sources : Array[(String, SourceSpec)] = match body.get("sources") {
    None => []
    Some(Object(m)) => {
      let out : Array[(String, SourceSpec)] = []
      let names : Array[String] = []
      for pair in m {
        let (name, value) = pair
        if name.length() == 0 {
          errors.push(SpecError::{
            path: "$.spec.sources",
            code: "bad-value",
            message: "source names must not be empty",
          })
        } else if names.contains(name) {
          errors.push(SpecError::{
            path: "$.spec.sources.\{name}",
            code: "bad-value",
            message: "duplicate source name",
          })
        } else {
          names.push(name)
          match value {
            Object(src) => {
              match parse_source_object(src, "$.spec.sources.\{name}", errors) {
                Some(spec) => out.push((name, spec))
                None => ()
              }
              match parse_source_cursor(src, "$.spec.sources.\{name}", errors) {
                Some(_) =>
                  errors.push(SpecError::{
                    path: "$.spec.sources.\{name}.cursor",
                    code: "bad-value",
                    message: "cursor on extra sources is not supported yet; only the primary source has task-level cursors",
                  })
                None => ()
              }
            }
            _ =>
              errors.push(SpecError::{
                path: "$.spec.sources.\{name}",
                code: "bad-type",
                message: "source must be an object",
              })
          }
        }
      }
      out
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "$.spec.sources",
        code: "bad-type",
        message: "sources must be an object of name -> source",
      })
      []
    }
  }
  // transforms (optional)
  let transforms : Array[TransformSpec] = match body.get("transforms") {
    None => []
    Some(Array(items)) => {
      let out : Array[TransformSpec] = []
      for i, item in items {
        let path = "$.spec.transforms[\{i}]"
        if item is Object(t) {
          // As-of fields are a closed set: a join/wasm field on an as-of node
          // is a typo, not something to ignore. Other node types retain their
          // existing accepted-key surface.
          let known_keys : Array[String] = [
            "type", "expr", "functions", "module", "operator", "config", "function",
            "pattern", "invert", "method", "url", "body", "headers", "mode", "cassette",
            "timeout_ms", "filter", "project", "unnest", "key", "on_error", "right",
            "how", "on", "window_ms", "left_time_field", "right_time_field", "time_format",
            "left_key", "right_key", "id", "table", "probe_key", "table_key", "probe_time_field",
            "table_time_field", "max_versions",
          ]
          let allowed_keys : Array[String] = match t.get("type") {
            Some(String("as-of")) =>
              [
                "type", "id", "table", "probe_key", "table_key", "probe_time_field",
                "table_time_field", "time_format", "max_versions", "functions",
              ]
            Some(String("result-event")) =>
              [
                "type", "env", "tenant", "pipeline", "rule_id", "rule_version", "config_version",
                "kind", "severity", "event_type", "title", "message", "alert_id_field",
                "entity_type", "entity_field", "status_field", "key_field", "notify",
                "notify_reason", "labels", "event_time_field", "event_time_format",
              ]
            _ => known_keys
          }
          reject_unknown_keys(path, t, allowed_keys, errors)
          match t.get("type") {
            Some(String("mbel-record")) => ()
            _ =>
              if t.contains("on_error") {
                errors.push(SpecError::{
                  path: "\{path}.on_error",
                  code: "unknown-field",
                  message: "on_error is only supported on mbel-record transforms",
                })
              }
          }
          match t.get("type") {
            Some(String("expr")) =>
              match t.get("expr") {
                Some(String(expr)) =>
                  if expr.length() == 0 {
                    errors.push(SpecError::{
                      path: "\{path}.expr",
                      code: "bad-value",
                      message: "expr must not be empty",
                    })
                  } else {
                    // the function-set reference is optional; when
                    // present it must name something, and the apply
                    // is what checks the name resolves (P6)
                    let functions = match t.get("functions") {
                      None => ""
                      Some(String(name)) =>
                        if name.length() == 0 {
                          errors.push(SpecError::{
                            path: "\{path}.functions",
                            code: "bad-value",
                            message: "functions must name a function set",
                          })
                          ""
                        } else {
                          name
                        }
                      Some(_) => {
                        errors.push(SpecError::{
                          path: "\{path}.functions",
                          code: "bad-type",
                          message: "functions must be a string (a function set name)",
                        })
                        ""
                      }
                    }
                    out.push(ExprTransform(expr, functions))
                  }
                _ =>
                  errors.push(SpecError::{
                    path: "\{path}.expr",
                    code: "missing-field",
                    message: "expr transforms require a string expr",
                  })
              }
            Some(String("wasm")) =>
              match t.get("module") {
                Some(String(mpath)) =>
                  if mpath.length() == 0 {
                    errors.push(SpecError::{
                      path: "\{path}.module",
                      code: "bad-value",
                      message: "module path must not be empty",
                    })
                  } else {
                    // operator config is guest-defined: the kernel only
                    // insists it be a JSON object, and passes the
                    // compact text through to mf_op_init.
                    match t.get("config") {
                      None => out.push(WasmTransform(mpath, "{}"))
                      Some(config) =>
                        if config is Object(_) {
                          out.push(WasmTransform(mpath, config.stringify()))
                        } else {
                          errors.push(SpecError::{
                            path: "\{path}.config",
                            code: "bad-type",
                            message: "config must be a JSON object",
                          })
                        }
                    }
                  }
                _ =>
                  errors.push(SpecError::{
                    path: "\{path}.module",
                    code: "missing-field",
                    message: "wasm transforms require a module path",
                  })
              }
            Some(String("builtin")) =>
              match t.get("operator") {
                Some(String(operator_id)) =>
                  if operator_id.length() == 0 {
                    errors.push(SpecError::{
                      path: "\{path}.operator",
                      code: "bad-value",
                      message: "builtin operator id must not be empty",
                    })
                  } else {
                    // The operator's config is interpreted by the operator;
                    // the kernel only insists it is a JSON object (same rule
                    // as a wasm transform's config).
                    match t.get("config") {
                      None => out.push(BuiltinTransform(operator_id, "{}"))
                      Some(config) =>
                        if config is Object(_) {
                          out.push(
                            BuiltinTransform(operator_id, config.stringify()),
                          )
                        } else {
                          errors.push(SpecError::{
                            path: "\{path}.config",
                            code: "bad-type",
                            message: "config must be a JSON object",
                          })
                        }
                    }
                  }
                _ =>
                  errors.push(SpecError::{
                    path: "\{path}.operator",
                    code: "missing-field",
                    message: "builtin transforms require an operator id (e.g. std.upper@1.0.0)",
                  })
              }
            Some(String("scalar")) =>
              match t.get("function") {
                Some(String(fname)) =>
                  if fname.length() == 0 {
                    errors.push(SpecError::{
                      path: "\{path}.function",
                      code: "bad-value",
                      message: "scalar transforms need a function name",
                    })
                  } else {
                    out.push(ScalarTransform(fname))
                  }
                _ =>
                  errors.push(SpecError::{
                    path: "\{path}.function",
                    code: "missing-field",
                    message: "scalar transforms require a function name (resolved in the node's scalar registry)",
                  })
              }
            Some(String("regex")) =>
              match t.get("pattern") {
                Some(String(pattern)) =>
                  if pattern.length() == 0 {
                    errors.push(SpecError::{
                      path: "\{path}.pattern",
                      code: "bad-value",
                      message: "regex pattern must not be empty",
                    })
                  } else {
                    let invert = match t.get("invert") {
                      None => false
                      Some(True) => true
                      Some(False) => false
                      Some(_) => {
                        errors.push(SpecError::{
                          path: "\{path}.invert",
                          code: "bad-type",
                          message: "invert must be a boolean",
                        })
                        false
                      }
                    }
                    out.push(RegexTransform(pattern, invert))
                  }
                _ =>
                  errors.push(SpecError::{
                    path: "\{path}.pattern",
                    code: "missing-field",
                    message: "regex transforms require a string pattern",
                  })
              }
            Some(String("callout")) => {
              let method = match t.get("method") {
                Some(String(m)) =>
                  if m == "GET" || m == "POST" {
                    Some(m)
                  } else {
                    errors.push(SpecError::{
                      path: "\{path}.method",
                      code: "bad-value",
                      message: "callout method must be GET or POST",
                    })
                    None
                  }
                _ => {
                  errors.push(SpecError::{
                    path: "\{path}.method",
                    code: "missing-field",
                    message: "callouts require a method (GET or POST)",
                  })
                  None
                }
              }
              let url = match t.get("url") {
                Some(String(u)) =>
                  if u.has_prefix("http://") && u.length() > 7 {
                    Some(u)
                  } else {
                    errors.push(SpecError::{
                      path: "\{path}.url",
                      code: "bad-value",
                      message: "callout urls must start with http:// (the host client speaks plain HTTP/1.1)",
                    })
                    None
                  }
                _ => {
                  errors.push(SpecError::{
                    path: "\{path}.url",
                    code: "missing-field",
                    message: "callouts require a url",
                  })
                  None
                }
              }
              // mode is required: determinism is a choice, and it has to be
              // the spec author's
              let mode = match t.get("mode") {
                Some(String(m)) =>
                  if m == "live" || m == "record" || m == "replay" {
                    Some(m)
                  } else {
                    errors.push(SpecError::{
                      path: "\{path}.mode",
                      code: "bad-value",
                      message: "callout mode must be live, record or replay",
                    })
                    None
                  }
                _ => {
                  errors.push(SpecError::{
                    path: "\{path}.mode",
                    code: "missing-field",
                    message: "callouts require a mode (live, record or replay): determinism is not defaulted",
                  })
                  None
                }
              }
              let cassette = match t.get("cassette") {
                Some(String(c)) => Some(c)
                Some(_) => {
                  errors.push(SpecError::{
                    path: "\{path}.cassette",
                    code: "bad-type",
                    message: "cassette must be a path string",
                  })
                  None
                }
                None => None
              }
              match mode {
                Some(m) =>
                  if m != "live" && cassette is None {
                    errors.push(SpecError::{
                      path: "\{path}.cassette",
                      code: "missing-field",
                      message: "record and replay modes require a cassette path",
                    })
                  }
                None => ()
              }
              let body = match t.get("body") {
                Some(String(b)) => Some(b)
                Some(_) => {
                  errors.push(SpecError::{
                    path: "\{path}.body",
                    code: "bad-type",
                    message: "callout body must be a string",
                  })
                  None
                }
                None => Some("")
              }
              let headers = match t.get("headers") {
                Some(Object(h)) => {
                  let out : Array[(String, String)] = []
                  for pair in h {
                    match pair.1 {
                      String(v) =>
                        if pair.0.length() == 0 {
                          errors.push(SpecError::{
                            path: "\{path}.headers",
                            code: "bad-value",
                            message: "header names must not be empty",
                          })
                        } else {
                          out.push((pair.0, v))
                        }
                      _ =>
                        errors.push(SpecError::{
                          path: "\{path}.headers.\{pair.0}",
                          code: "bad-type",
                          message: "header values must be strings",
                        })
                    }
                  }
                  Some(out)
                }
                Some(_) => {
                  errors.push(SpecError::{
                    path: "\{path}.headers",
                    code: "bad-type",
                    message: "headers must be an object",
                  })
                  None
                }
                None => Some([])
              }
              let timeout_ms = match t.get("timeout_ms") {
                Some(Number(n)) => {
                  let v = n.to_int()
                  if v <= 0 {
                    errors.push(SpecError::{
                      path: "\{path}.timeout_ms",
                      code: "bad-value",
                      message: "timeout_ms must be positive",
                    })
                    None
                  } else {
                    Some(v)
                  }
                }
                Some(_) => {
                  errors.push(SpecError::{
                    path: "\{path}.timeout_ms",
                    code: "bad-type",
                    message: "timeout_ms must be a number",
                  })
                  None
                }
                None => Some(2000)
              }
              reject_unknown_keys(
                path,
                t,
                [
                  "type", "method", "url", "body", "headers", "mode", "cassette",
                  "timeout_ms",
                ],
                errors,
              )
              match (method, url, mode, body, headers, timeout_ms) {
                (
                  Some(method),
                  Some(url),
                  Some(mode),
                  Some(body),
                  Some(headers),
                  Some(timeout_ms),
                ) =>
                  out.push(
                    CalloutTransform(CalloutSpec::{
                      method,
                      url,
                      body,
                      headers,
                      mode,
                      cassette: match cassette {
                        Some(c) => c
                        None => ""
                      },
                      timeout_ms,
                    }),
                  )
                (_, _, _, _, _, _) => ()
              }
            }
            Some(String("mbel-record")) =>
              match parse_record_spec(t, path, errors) {
                Some(spec) => out.push(RecordTransform(spec))
                None => ()
              }
            Some(String("join")) =>
              match parse_join_spec(t, path, errors) {
                Some(spec) => out.push(JoinTransform(spec))
                None => ()
              }
            Some(String("as-of")) =>
              match parse_asof_spec(t, path, errors) {
                Some(spec) => out.push(AsOfTransform(spec))
                None => ()
              }
            Some(String("result-event")) =>
              match @result.parse_result_event_config(t, path) {
                Ok(cfg) => out.push(ResultEventTransform(cfg))
                Err(issues) =>
                  for iss in issues {
                    errors.push(SpecError::{
                      path: iss.path,
                      code: iss.code,
                      message: iss.message,
                    })
                  }
              }
            Some(String(other)) =>
              errors.push(SpecError::{
                path: "\{path}.type",
                code: "bad-value",
                message: "unknown transform type \"\{other}\" (supported: expr, wasm, builtin, scalar, regex, callout, mbel-record, join, as-of, result-event)",
              })
            _ =>
              errors.push(SpecError::{
                path: "\{path}.type",
                code: "bad-type",
                message: "must be a string",
              })
          }
        } else {
          errors.push(SpecError::{
            path,
            code: "bad-type",
            message: "transform must be an object",
          })
        }
      }
      out
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "$.spec.transforms",
        code: "bad-type",
        message: "must be an array",
      })
      []
    }
  }
  // A join's right handle must name one of the declared extra sources;
  // catching it here keeps a typo from becoming a runtime miss.
  for i, t in transforms {
    if t is JoinTransform(j) {
      let mut found = false
      for _, pair in sources {
        let (name, _) = pair
        if name == j.right {
          found = true
          break
        }
      }
      if !found {
        errors.push(SpecError::{
          path: "$.spec.transforms[\{i}].right",
          code: "bad-value",
          message: "join right source '\{j.right}' is not declared in spec.sources",
        })
      }
    }
  }
  // An as-of table handle must name a declared extra source, and its id is
  // the stable state identity: duplicates would make two nodes share rows.
  let asof_ids : Array[String] = []
  for i, t in transforms {
    if t is AsOfTransform(a) {
      let mut found = false
      for _, pair in sources {
        let (name, _) = pair
        if name == a.table {
          found = true
          break
        }
      }
      if !found {
        errors.push(SpecError::{
          path: "$.spec.transforms[\{i}].table",
          code: "bad-value",
          message: "as-of table source '\{a.table}' is not declared in spec.sources",
        })
      }
      if asof_ids.contains(a.id) {
        errors.push(SpecError::{
          path: "$.spec.transforms[\{i}].id",
          code: "bad-value",
          message: "duplicate as-of id '\{a.id}' in this pipeline",
        })
      } else {
        asof_ids.push(a.id)
      }
    }
  }
  // topic
  let topic : TopicSpec? = match body.get("topic") {
    Some(Object(t)) => {
      reject_unknown_keys("$.spec.topic", t, ["name"], errors)
      match t.get("name") {
        Some(String(name)) =>
          if valid_topic_name(name) {
            Some(TopicSpec::{ name, })
          } else {
            errors.push(SpecError::{
              path: "$.spec.topic.name",
              code: "bad-name",
              message: "must be 1..128 of [a-z0-9._-] (ASCII)",
            })
            None
          }
        _ => {
          errors.push(SpecError::{
            path: "$.spec.topic.name",
            code: "missing-field",
            message: "required string",
          })
          None
        }
      }
    }
    _ => {
      errors.push(SpecError::{
        path: "$.spec.topic",
        code: "missing-field",
        message: "required object",
      })
      None
    }
  }
  // sink / sinks: one legacy `sink` object or a `sinks` array of them.
  let sink_present = body.contains("sink")
  let sinks_present = body.contains("sinks")
  if sink_present && sinks_present {
    errors.push(SpecError::{
      path: "$.spec",
      code: "bad-value",
      message: "specify either sink or sinks, not both",
    })
  }
  let single_sink : SinkSpec? = match body.get("sink") {
    None => None
    Some(Object(sk)) => parse_sink_object(sk, "$.spec.sink", errors)
    Some(_) => {
      errors.push(SpecError::{
        path: "$.spec.sink",
        code: "bad-type",
        message: "must be an object",
      })
      None
    }
  }
  let sink_list : Array[SinkSpec] = match body.get("sinks") {
    None => []
    Some(Array(items)) => {
      if items.length() == 0 {
        errors.push(SpecError::{
          path: "$.spec.sinks",
          code: "bad-value",
          message: "sinks must contain at least one sink",
        })
      }
      let out : Array[SinkSpec] = []
      for i, item in items {
        match item {
          Object(sk) =>
            match parse_sink_object(sk, "$.spec.sinks[\{i}]", errors) {
              Some(spec) => out.push(spec)
              None => ()
            }
          _ =>
            errors.push(SpecError::{
              path: "$.spec.sinks[\{i}]",
              code: "bad-type",
              message: "must be an object",
            })
        }
      }
      out
    }
    Some(_) => {
      errors.push(SpecError::{
        path: "$.spec.sinks",
        code: "bad-type",
        message: "must be an array of sink objects",
      })
      []
    }
  }
  let sinks : Array[SinkSpec] = if sinks_present {
    sink_list
  } else {
    match single_sink {
      Some(spec) => [spec]
      None => []
    }
  }
  let sink : SinkSpec? = if sinks.length() > 0 { Some(sinks[0]) } else { None }
  if !sink_present && !sinks_present {
    errors.push(SpecError::{
      path: "$.spec.sink",
      code: "missing-field",
      message: "required object (or a sinks array)",
    })
  }
  match (source, topic, sink) {
    (Some(source), Some(topic), Some(sink)) => {
      let state = parse_state(body, topic, errors)
      let state_scope = parse_state_scope(body, errors)
      // A projection ledger must not write into the pipeline's data topic or
      // its state topic (a ledger in the state log would corrupt recovery, and
      // a ledger in the data topic is a ring).
      for i, s in sinks {
        if s is ResultProjection(projection) {
          let sink_path = if sinks_present {
            "$.spec.sinks[\{i}]"
          } else {
            "$.spec.sink"
          }
          match projection.ledger_topic {
            Some(ledger) => {
              if ledger == topic.name {
                errors.push(SpecError::{
                  path: "\{sink_path}.ledger_topic",
                  code: "bad-value",
                  message: "ledger topic must differ from the data topic (\{topic.name})",
                })
              }
              match state {
                Some(state_topic) =>
                  if ledger == state_topic {
                    errors.push(SpecError::{
                      path: "\{sink_path}.ledger_topic",
                      code: "bad-value",
                      message: "ledger topic must differ from the state topic (\{state_topic})",
                    })
                  }
                None => ()
              }
            }
            None => ()
          }
        }
      }
      let dead_letter = match body.get("dead_letter") {
        None => None
        Some(Object(o)) => {
          reject_unknown_keys("$.spec.dead_letter", o, ["topic"], errors)
          match o.get("topic") {
            Some(String(name)) =>
              if !valid_topic_name(name) {
                errors.push(SpecError::{
                  path: "$.spec.dead_letter.topic",
                  code: "bad-name",
                  message: "must be 1..128 of [a-z0-9._-] (ASCII)",
                })
                None
              } else {
                Some(name)
              }
            Some(_) => {
              errors.push(SpecError::{
                path: "$.spec.dead_letter.topic",
                code: "bad-type",
                message: "must be a string topic name",
              })
              None
            }
            None => {
              errors.push(SpecError::{
                path: "$.spec.dead_letter.topic",
                code: "missing-field",
                message: "dead_letter requires a topic",
              })
              None
            }
          }
        }
        Some(_) => {
          errors.push(SpecError::{
            path: "$.spec.dead_letter",
            code: "bad-type",
            message: "must be an object {\"topic\": \"...\"}",
          })
          None
        }
      }
      for s in sinks {
        check_topic_wiring(source, topic, s, state, errors)
      }
      match dead_letter {
        Some(dlq) =>
          if dlq == topic.name {
            errors.push(SpecError::{
              path: "$.spec.dead_letter.topic",
              code: "bad-value",
              message: "dead-letter topic must differ from the data topic",
            })
          } else {
            match state {
              Some(st) =>
                if dlq == st {
                  errors.push(SpecError::{
                    path: "$.spec.dead_letter.topic",
                    code: "bad-value",
                    message: "dead-letter topic must differ from the state topic",
                  })
                }
              None => ()
            }
            for s in sinks {
              match s {
                TopicSink(name) =>
                  if dlq == name {
                    errors.push(SpecError::{
                      path: "$.spec.dead_letter",
                      code: "bad-value",
                      message: "dead-letter topic must differ from the sink topic",
                    })
                  }
                _ => ()
              }
            }
          }
        None => ()
      }
      Some(
        (
          source, sources, cursors, transforms, topic, sink, sinks, state, state_scope,
          dead_letter, watermark_idle_ms, watermark_eof_flush, watermark_event_time,
          outbox, transactional,
        ),
      )
    }
    (_, _, _) => None
  }
}

///|
/// Normalizes a topic source's `from` field. Absent means "beginning" (read
/// the log as it is, which is what makes a relay deterministic on a fresh
/// data dir). Accepted: "beginning", "end", or a non-negative offset as a
/// JSON number.
fn normalize_topic_from(from : Json?, errors : Array[SpecError]) -> String? {
  match from {
    None => Some("beginning")
    Some(String("beginning")) => Some("beginning")
    Some(String("end")) => Some("end")
    Some(Number(n)) =>
      if n < 0.0 || n.to_int64().to_double() != n {
        errors.push(SpecError::{
          path: "$.spec.source.from",
          code: "bad-value",
          message: "an offset must be a non-negative whole number",
        })
        None
      } else {
        Some("offset:\{n.to_int64()}")
      }
    Some(_) => {
      errors.push(SpecError::{
        path: "$.spec.source.from",
        code: "bad-value",
        message: "from must be \"beginning\", \"end\", or a non-negative offset",
      })
      None
    }
  }
}

///|
/// The cross-field rules that make a topic wiring a wiring rather than a
/// pile of fields (P31/T116). They live here, in the one parser both
/// `pipeline apply` and `pipeline run` go through, so a spec cannot be
/// accepted by one and refused by the other.
///
/// The rules, and why each is not optional:
///
///   * a topic SOURCE must name the same topic as `$.spec.topic`. The
///     applied topology is what `consume --remote` replays over a topic, so
///     if a pipeline consumed one topic and declared another, the applied
///     view would describe traffic the pipeline never saw. It also kills the
///     copy: reading a topic and appending the same records to another one
///     would double the data for no reason.
///   * the SINK topic must differ from the source/data topic (that is a
///     ring: a pipeline that writes what it reads runs forever), from the
///     state topic (an operator's memory is not a data topic), and vice
///     versa.
fn check_topic_wiring(
  source : SourceSpec,
  topic : TopicSpec,
  sink : SinkSpec,
  state : String?,
  errors : Array[SpecError],
) -> Unit {
  match source {
    TopicSource(name, _) =>
      if name != topic.name {
        errors.push(SpecError::{
          path: "$.spec.source.name",
          code: "bad-value",
          message: "a topic source must name the pipeline's own topic (\"\{topic.name}\"); a pipeline whose applied topology described a different topic than it read would describe traffic it never saw",
        })
      }
    _ => ()
  }
  match sink {
    TopicSink(name) => {
      if name == topic.name {
        errors.push(SpecError::{
          path: "$.spec.sink.name",
          code: "bad-value",
          message: "a ring: the sink topic is also the pipeline's source/data topic",
        })
      }
      match state {
        Some(state_topic) =>
          if name == state_topic {
            errors.push(SpecError::{
              path: "$.spec.sink.name",
              code: "bad-value",
              message: "the sink topic is the state topic; an operator's memory is not a data topic",
            })
          }
        None => ()
      }
    }
    _ => ()
  }
  // "state == source" needs no rule of its own: a topic source must name the
  // pipeline's own topic (above), so state == source IS state == data topic,
  // which parse_state already refuses. A rule that can never fire would be a
  // lie about what this function covers — the gate keeps the case and asserts
  // the message that actually fires.
}

///|
fn reject_unknown_keys(
  path : String,
  obj : Map[String, Json],
  allowed : Array[String],
  errors : Array[SpecError],
) -> Unit {
  for key, _ in obj {
    let mut known = false
    for a in allowed {
      if key == a {
        known = true
      }
    }
    if !known {
      errors.push(SpecError::{
        path: "\{path}.\{key}",
        code: "unknown-field",
        message: "not allowed here",
      })
    }
  }
}

///|
/// DNS-1123 label: lowercase alphanumerics and '-', must start and
/// end alphanumeric, max 63 chars.
fn is_dns_label(s : String) -> Bool {
  if s.length() == 0 || s.length() > 63 {
    return false
  }
  for i in 0..<s.length() {
    let c = s[i]
    let ok = (c >= 97 && c <= 122) ||
      (c >= 48 && c <= 57) ||
      (c == 45 && i > 0 && i < s.length() - 1)
    if !ok {
      return false
    }
  }
  true
}

///|
/// Topic names share one whitelist across spec validation and the
/// CLI data-dir layout: 1..128 of [a-z0-9._-] (ASCII code points).
pub fn valid_topic_name(s : String) -> Bool {
  if s.length() == 0 || s.length() > 128 {
    return false
  }
  for i in 0..<s.length() {
    let c = s[i]
    let ok = (c >= 97 && c <= 122) ||
      (c >= 48 && c <= 57) ||
      c == 45 ||
      c == 46 ||
      c == 95
    if !ok {
      return false
    }
  }
  true
}
