// SPDX-License-Identifier: Apache-2.0
// Deterministic canonical JSON and plan identity. A plan_id is a content hash
// over the request spec AND the state the plan was computed against (the
// current applied task set / flow record and data-dir identity). No clock, no
// randomness: re-running plan on the same inputs yields the same id, and any
// state change that would make apply differ yields a different one.

///|
fn lex_compare(a : String, b : String) -> Int32 {
  let na = a.length()
  let nb = b.length()
  let n = if na < nb { na } else { nb }
  let mut i = 0
  while i < n {
    let ca = a.unsafe_charcode_at(i)
    let cb = b.unsafe_charcode_at(i)
    if ca < cb {
      return -1
    }
    if ca > cb {
      return 1
    }
    i = i + 1
  }
  if na < nb {
    -1
  } else if na > nb {
    1
  } else {
    0
  }
}

///|
/// Deterministic JSON text: object keys sorted by UTF-16 code unit, arrays
/// preserved, no whitespace. The same canonical form is used for plan ids and
/// for the model-visible tool result text.
pub fn canonical_json(value : Json) -> String {
  match value {
    Object(obj) => {
      let keys : Array[String] = []
      for key, _ in obj {
        keys.push(key)
      }
      keys.sort_by(fn(a, b) { lex_compare(a, b) })
      let sb = StringBuilder::new()
      sb.write_string("{")
      let mut first = true
      for key in keys {
        if !first {
          sb.write_string(",")
        }
        first = false
        sb.write_string(Json::string(key).stringify())
        sb.write_string(":")
        match obj.get(key) {
          Some(item) => sb.write_string(canonical_json(item))
          None => ()
        }
      }
      sb.write_string("}")
      sb.to_string()
    }
    Array(items) => {
      let sb = StringBuilder::new()
      sb.write_string("[")
      let mut first = true
      for item in items {
        if !first {
          sb.write_string(",")
        }
        first = false
        sb.write_string(canonical_json(item))
      }
      sb.write_string("]")
      sb.to_string()
    }
    String(s) => Json::string(s).stringify()
    other => other.stringify()
  }
}

///|
/// Lowercase hex SHA-256 of the UTF-8 bytes of `text`.
pub fn sha256_hex(text : String) -> String {
  @codec.hex_encode(@codec.sha256(@utf8.encode(text)))
}

///|
/// Lowercase hex SHA-256 of the canonical JSON of `value`.
pub fn canonical_sha256(value : Json) -> String {
  sha256_hex(canonical_json(value))
}

///|
/// The content hash of a plan: kind (pipeline/flow), the spec, the state the
/// plan was computed against, and the target data-dir identity.
pub fn plan_id(
  kind : String,
  spec : Json,
  state : Json,
  data_dir : String,
) -> String {
  let doc : Map[String, Json] = {}
  doc["kind"] = Json::string(kind)
  doc["spec"] = spec
  doc["state"] = state
  doc["data_dir"] = Json::string(data_dir)
  "sha256:\{canonical_sha256(Json::object(doc))}"
}

///|
/// The spec hash recorded in audit lines (no state, no data-dir).
pub fn spec_sha(spec : Json) -> String {
  canonical_sha256(spec)
}
