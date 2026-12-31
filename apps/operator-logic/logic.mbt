// SPDX-License-Identifier: Apache-2.0
// apps/operator-logic: the ONE implementation of an operator's config
// contract and batch semantics. The wasm guest wrapper (apps/operator-*)
// and the compiled-in native wrapper (apps/operator-native) both call
// these functions; neither reimplements the rules.
//
// The functions are pure: config in, records in -> records out. They do
// not read IO, clocks or randomness, and they keep no mutable globals.
// A wrapper owns its instance state (a wasm global or a native closure).

///|
fn check_keys(
  cfg : Map[String, Json],
  allowed : Array[String],
) -> Result[Unit, String] {
  for key in cfg.keys() {
    if !allowed.contains(key) {
      return Err("unknown config key '\{key}'")
    }
  }
  Ok(())
}

///|
/// Constant-key stamper. Config: `{"key": "..."}` (required, non-empty).
pub(all) struct KeyConstConfig {
  key : String
}

///|
pub fn KeyConstConfig::parse(
  cfg : Map[String, Json],
) -> Result[KeyConstConfig, String] {
  match check_keys(cfg, ["key"]) {
    Err(e) => return Err(e)
    Ok(_) => ()
  }
  match @sdk.config_string(cfg, "key") {
    Some(text) =>
      if text.length() == 0 {
        Err("config key 'key' must not be empty")
      } else {
        Ok(KeyConstConfig::{ key: text, })
      }
    None => Err("config requires a non-empty string 'key'")
  }
}

///|
pub fn KeyConstConfig::process(
  self : KeyConstConfig,
  records : Array[@protocol.Record],
) -> Result[Array[@protocol.Record], String] {
  let out : Array[@protocol.Record] = []
  for r in records {
    out.push(@protocol.Record::{
      timestamp: r.timestamp,
      key: @utf8.encode(self.key),
      value: r.value,
      headers: r.headers,
    })
  }
  Ok(out)
}

///|
/// Length/needle filter. Config: `{}`, `{"min_len": N}` and/or
/// `{"contains": "text"}`; rules given together must all hold. Length is
/// the byte length of the opaque value, matching the wire payload.
pub(all) struct FilterConfig {
  min_len : Int32?
  contains : String?
}

///|
pub fn FilterConfig::parse(
  cfg : Map[String, Json],
) -> Result[FilterConfig, String] {
  match check_keys(cfg, ["min_len", "contains"]) {
    Err(e) => return Err(e)
    Ok(_) => ()
  }
  let min_len : Int32? = match cfg.get("min_len") {
    Some(_) =>
      match @sdk.config_int(cfg, "min_len") {
        Some(n) =>
          if n < 0 {
            return Err("config key 'min_len' must be a non-negative integer")
          } else {
            Some(n)
          }
        None =>
          return Err("config key 'min_len' must be a non-negative integer")
      }
    None => None
  }
  let contains : String? = match cfg.get("contains") {
    Some(_) =>
      match @sdk.config_string(cfg, "contains") {
        Some(s) => Some(s)
        None => return Err("config key 'contains' must be a string")
      }
    None => None
  }
  Ok(FilterConfig::{ min_len, contains, })
}

///|
pub fn FilterConfig::process(
  self : FilterConfig,
  records : Array[@protocol.Record],
) -> Result[Array[@protocol.Record], String] {
  let out : Array[@protocol.Record] = []
  for r in records {
    let value = @utf8.decode_lossy(r.value[0:r.value.length()])
    let mut keep = true
    match self.min_len {
      Some(n) => if value.length() < n { keep = false }
      None => ()
    }
    match self.contains {
      Some(s) => if !value.contains(s) { keep = false }
      None => ()
    }
    if keep {
      out.push(r)
    }
  }
  Ok(out)
}

///|
/// JSON field predicate. Config:
/// `{"field": "...", "op": "lt|le|gt|ge|eq|ne", "value": <number|string|bool>, "missing": "drop|keep"}`.
/// `missing` decides for a field that is absent or not JSON; the default
/// is `drop`.
pub(all) struct PredicateConfig {
  field : String
  op : String
  number : Double
  text : String
  boolean : Bool
  /// 0 = number, 1 = text, 2 = bool
  kind : Int32
  keep_missing : Bool
}

///|
pub fn PredicateConfig::parse(
  cfg : Map[String, Json],
) -> Result[PredicateConfig, String] {
  match check_keys(cfg, ["field", "op", "value", "missing"]) {
    Err(e) => return Err(e)
    Ok(_) => ()
  }
  let field = match @sdk.config_string(cfg, "field") {
    Some(f) =>
      if f.length() == 0 {
        return Err("config key 'field' must not be empty")
      } else {
        f
      }
    None => return Err("config requires a string 'field'")
  }
  let op = match @sdk.config_string(cfg, "op") {
    Some(op) =>
      match op {
        "lt" | "le" | "gt" | "ge" | "eq" | "ne" => op
        _ =>
          return Err(
            "config key 'op' must be one of lt/le/gt/ge/eq/ne (got '\{op}')",
          )
      }
    None => return Err("config requires a string 'op'")
  }
  let mut kind = 0
  let mut number = 0.0
  let mut text = ""
  let mut boolean = false
  match cfg.get("value") {
    Some(Number(d)) => {
      kind = 0
      number = d
    }
    Some(String(s)) => {
      kind = 1
      text = s
    }
    Some(True) => {
      kind = 2
      boolean = true
    }
    Some(False) => {
      kind = 2
      boolean = false
    }
    _ =>
      return Err("config key 'value' must be a number, a string or a boolean")
  }
  let keep_missing = match cfg.get("missing") {
    None | Some(String("drop")) => false
    Some(String("keep")) => true
    Some(_) => return Err("config key 'missing' must be 'drop' or 'keep'")
  }
  Ok(PredicateConfig::{ field, op, number, text, boolean, kind, keep_missing, })
}

///|
fn predicate_satisfies(
  cfg : PredicateConfig,
  value : Bytes,
) -> Result[Bool?, String] {
  match @sdk.json_field(value, cfg.field) {
    Err(e) => Err(e)
    Ok(None) => Ok(None)
    Ok(Some(@sdk.ScalarNull)) => Ok(Some(false))
    Ok(Some(@sdk.ScalarNumber(n))) =>
      if cfg.kind != 0 {
        Ok(Some(false))
      } else {
        Ok(
          Some(
            match cfg.op {
              "lt" => n < cfg.number
              "le" => n <= cfg.number
              "gt" => n > cfg.number
              "ge" => n >= cfg.number
              "eq" => n == cfg.number
              "ne" => n != cfg.number
              _ => return Err("unknown operator \{cfg.op}")
            },
          ),
        )
      }
    Ok(Some(@sdk.ScalarText(s))) =>
      if cfg.kind != 1 {
        Ok(Some(false))
      } else {
        match cfg.op {
          "eq" => Ok(Some(s == cfg.text))
          "ne" => Ok(Some(s != cfg.text))
          _ => Err("operator \{cfg.op} does not apply to text")
        }
      }
    Ok(Some(@sdk.ScalarBool(b))) =>
      if cfg.kind != 2 {
        Ok(Some(false))
      } else {
        match cfg.op {
          "eq" => Ok(Some(b == cfg.boolean))
          "ne" => Ok(Some(b != cfg.boolean))
          _ => Err("operator \{cfg.op} does not apply to booleans")
        }
      }
  }
}

///|
pub fn PredicateConfig::process(
  self : PredicateConfig,
  records : Array[@protocol.Record],
) -> Result[Array[@protocol.Record], String] {
  let out : Array[@protocol.Record] = []
  for r in records {
    let verdict = match predicate_satisfies(self, r.value) {
      Ok(Some(b)) => b
      Ok(None) => self.keep_missing
      Err(_) => self.keep_missing
    }
    if verdict {
      out.push(r)
    }
  }
  Ok(out)
}

///|
/// Key-from-field mapper. Config: `{"field": "..."}` plus optional
/// `map` (string -> non-empty string), `default` (non-empty string) and
/// `lowercase` (bool). Precedence is map, then default, then the field
/// value itself; a missing/null/non-integral field is an error unless a
/// default was configured.
pub(all) struct KeyFieldConfig {
  field : String
  default : String
  has_default : Bool
  lowercase : Bool
  labels : Map[String, String]
}

///|
pub fn KeyFieldConfig::parse(
  cfg : Map[String, Json],
) -> Result[KeyFieldConfig, String] {
  match check_keys(cfg, ["field", "map", "default", "lowercase"]) {
    Err(e) => return Err(e)
    Ok(_) => ()
  }
  let field = match @sdk.config_string(cfg, "field") {
    Some(f) =>
      if f.length() == 0 {
        return Err("config key 'field' must not be empty")
      } else {
        f
      }
    None => return Err("config requires a string 'field'")
  }
  let default = match cfg.get("default") {
    None => ""
    Some(String(d)) =>
      if d.length() == 0 {
        return Err("config key 'default' must not be empty")
      } else {
        d
      }
    Some(_) => return Err("config key 'default' must be a string")
  }
  let has_default = cfg.get("default") is Some(_)
  let lowercase = match cfg.get("lowercase") {
    None => false
    Some(True) => true
    Some(False) => false
    Some(_) => return Err("config key 'lowercase' must be a boolean")
  }
  let labels : Map[String, String] = {}
  match cfg.get("map") {
    None => ()
    Some(Object(table)) =>
      for pair in table {
        match pair.1 {
          String(label) =>
            if label.length() == 0 {
              return Err("config key 'map' values must not be empty")
            } else {
              labels[pair.0] = label
            }
          _ => return Err("config key 'map' must map strings to strings")
        }
      }
    Some(_) => return Err("config key 'map' must be an object")
  }
  Ok(KeyFieldConfig::{ field, default, has_default, lowercase, labels, })
}

///|
/// Reads one JSON field as key text: text stays itself, an integral
/// number and a boolean stringify, null and missing are errors (the
/// caller may substitute its `default`).
fn keyfield_text(value : Bytes, field : String) -> Result[String, String] {
  match @sdk.json_field(value, field) {
    Ok(Some(@sdk.ScalarText(text))) => Ok(text)
    Ok(Some(@sdk.ScalarNumber(d))) => {
      let n = d.to_int64()
      if n.to_double() == d {
        Ok(n.to_string())
      } else {
        Err("field \{field} is not an integer; keys are text")
      }
    }
    Ok(Some(@sdk.ScalarBool(b))) => Ok(b.to_string())
    Ok(Some(@sdk.ScalarNull)) => Err("field \{field} is null")
    Ok(None) => Err("field \{field} is missing")
    Err(e) => Err(e)
  }
}

///|
pub fn KeyFieldConfig::process(
  self : KeyFieldConfig,
  records : Array[@protocol.Record],
) -> Result[Array[@protocol.Record], String] {
  let out : Array[@protocol.Record] = []
  for r in records {
    let label = match keyfield_text(r.value, self.field) {
      Ok(text) =>
        match self.labels.get(text) {
          Some(label) => label
          None => if self.has_default { self.default } else { text }
        }
      Err(e) => if self.has_default { self.default } else { return Err(e) }
    }
    out.push(@protocol.Record::{
      timestamp: r.timestamp,
      key: @utf8.encode(if self.lowercase { label.to_lower() } else { label }),
      value: r.value,
      headers: r.headers,
    })
  }
  Ok(out)
}
