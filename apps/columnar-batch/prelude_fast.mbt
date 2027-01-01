// SPDX-License-Identifier: Apache-2.0
// Speculative fast path for the initial unnest prelude.
//
// The row engine remains the semantic authority for the first mbel-record:
// it compiles and evaluates the full mbel language. This file recognizes a
// conservative subset of that prelude (one `payload.<path>` unnest, scalar
// item projections, no filter, constant/item-key, standard `float`/`int`/
// `replace` conversions) and builds the typed table directly from parsed
// JSON. Any shape or value it does not recognize returns None and the caller
// runs the row engine as before. It is an optimization, not a second
// semantics: when in doubt it falls back rather than inventing an error.

///|
fn ident_path(ast : @ast.AstNode) -> Array[String]? {
  match ast.node_type {
    @ast.IdentifierNode =>
      if ast.relative {
        None
      } else {
        match ast.from {
          None => Some([ast.ident_name])
          Some(root) =>
            match ident_path(root) {
              Some(path) => {
                path.push(ast.ident_name)
                Some(path)
              }
              None => None
            }
        }
      }
    _ => None
  }
}

///|
fn json_path_get(root : Json, path : Array[String], from : Int32) -> Json? {
  let mut cur = root
  let mut i = from
  while i < path.length() {
    cur = match cur {
      Object(obj) =>
        match obj.get(path[i]) {
          Some(v) => v
          None => return None
        }
      _ => return None
    }
    i += 1
  }
  Some(cur)
}

///|
fn prelude_replace_all(s : String, old : String, new : String) -> String {
  if old == "" {
    return s
  }
  let out = StringBuilder::new()
  let n = s.length()
  let m = old.length()
  let mut i = 0
  while i < n {
    if i + m <= n && s[i:i + m].to_owned() == old {
      out.write_string(new)
      i += m
    } else {
      out.write_char(s[i].to_int().unsafe_to_char())
      i += 1
    }
  }
  out.to_string()
}

///|
fn json_number_text_to_double(d : Double) -> Double? {
  if d != d || d == 1.0 / 0.0 || d == -1.0 / 0.0 {
    None
  } else {
    Some(d)
  }
}

///|
fn prelude_float_of(v : Json) -> Double? {
  match v {
    Number(n, ..) => Some(n)
    String(s) => {
      let d = @evaluator.parse_decimal(s)
      json_number_text_to_double(d)
    }
    _ => None
  }
}

///|
fn prelude_int_of(v : Json) -> Int64? {
  let d = match v {
    Number(n, ..) => Some(n)
    String(s) => json_number_text_to_double(@evaluator.parse_decimal(s))
    _ => None
  }
  match d {
    Some(x) =>
      if x.abs() > 9007199254740991.0 {
        None
      } else {
        let t = if x < 0.0 { -(-x).floor() } else { x.floor() }
        Some(t.to_int64())
      }
    None => None
  }
}

///|
fn prelude_eval(ast : @ast.AstNode, payload : Json, item : Json?) -> Json? {
  match ast.node_type {
    @ast.LiteralNode =>
      match ast.value {
        @ast.StrVal(s) => Some(Json::string(s))
        @ast.NumVal(n) => Some(Json::number(n))
        @ast.IntVal(n) => Some(Json::number(n.to_double()))
        @ast.BoolVal(b) => Some(Json::boolean(b))
        @ast.NullVal => Some(Json::null())
        _ => None
      }
    @ast.IdentifierNode =>
      match ident_path(ast) {
        Some(path) =>
          if path[0] == "payload" {
            json_path_get(payload, path, 1)
          } else if path[0] == "item" {
            match item {
              Some(it) => json_path_get(it, path, 1)
              None => None
            }
          } else {
            None
          }
        None => None
      }
    @ast.FilterExpressionNode => {
      if ast.filter_relative {
        return None
      }
      let subject = match ast.subject {
        Some(s) => s
        None => return None
      }
      let index_ast = match ast.filter_expr {
        Some(e) => e
        None => return None
      }
      let idx = match index_ast.node_type {
        @ast.LiteralNode =>
          match index_ast.value {
            @ast.IntVal(i) => Some(i)
            @ast.NumVal(n) =>
              if n.floor() == n {
                Some(n.to_int64())
              } else {
                None
              }
            _ => None
          }
        _ => None
      }
      let idx = match idx {
        Some(i) => i
        None => return None
      }
      let base = match prelude_eval(subject, payload, item) {
        Some(v) => v
        None => return None
      }
      match base {
        Array(xs) =>
          if idx >= 0L && idx < xs.length().to_int64() {
            Some(xs[idx.to_int()])
          } else {
            None
          }
        _ => None
      }
    }
    @ast.FunctionCallNode => {
      let name = ast.func_name
      let args = ast.args
      match name {
        "replace" =>
          if args.length() != 3 {
            None
          } else {
            let a = match prelude_eval(args[0], payload, item) {
              Some(v) => v
              None => return None
            }
            let b = match prelude_eval(args[1], payload, item) {
              Some(v) => v
              None => return None
            }
            let c = match prelude_eval(args[2], payload, item) {
              Some(v) => v
              None => return None
            }
            match (a, b, c) {
              (String(s), String(old), String(new)) =>
                Some(Json::string(prelude_replace_all(s, old, new)))
              _ => None
            }
          }
        "float" =>
          if args.length() != 1 {
            None
          } else {
            let v = match prelude_eval(args[0], payload, item) {
              Some(v) => v
              None => return None
            }
            match prelude_float_of(v) {
              Some(n) => Some(Json::number(n))
              None => None
            }
          }
        "int" =>
          if args.length() != 1 {
            None
          } else {
            let v = match prelude_eval(args[0], payload, item) {
              Some(v) => v
              None => return None
            }
            match prelude_int_of(v) {
              Some(n) => Some(Json::number(n.to_double()))
              None => None
            }
          }
        _ => None
      }
    }
    _ => None
  }
}

///|
/// Builds a typed table from per-row field JSON values. Returns None on a
/// mixed/unsupported column shape so the row-engine prelude decides.
fn table_of_json_columns(
  names : Array[String],
  columns : Array[Array[Json]],
  keys : Array[String],
  key_bytes : Array[Bytes],
  ts : Array[Int64],
  headers : Array[Array[(Bytes, Bytes)]],
) -> Table? {
  let n = keys.length()
  if n == 0 {
    return Some(Table::{
      n: 0,
      names: [],
      cols: [],
      keys: [],
      key_bytes: [],
      ts: [],
      headers: [],
    })
  }
  let cols : Array[Col] = []
  for j, _name in names {
    let vals = columns[j]
    let mut has_string = false
    let mut has_number = false
    for v in vals {
      match v {
        String(_) => has_string = true
        Number(_, ..) => has_number = true
        Null => ()
        _ => return None
      }
    }
    if has_string && has_number {
      return None
    }
    if has_string {
      let arr : Array[String] = Array::make(n, "")
      for i, v in vals {
        match v {
          String(s) => arr[i] = s
          Null => ()
          _ => return None
        }
      }
      cols.push(Col::Str(arr))
    } else {
      let arr : Array[Double] = Array::make(n, 0.0)
      let ok : Array[Bool] = Array::make(n, false)
      for i, v in vals {
        match v {
          Number(x, ..) => {
            arr[i] = x
            ok[i] = true
          }
          Null => ()
          _ => return None
        }
      }
      cols.push(Col::Num(arr, ok))
    }
  }
  Some(Table::{ n, names, cols, keys, key_bytes, ts, headers, })
}

///|
/// Attempts the fast prelude over already-pulled records. `None` means: use
/// the row-engine prelude. Used by both the offline batch reader (which turns
/// file lines into records) and the streaming columnar engine.
fn try_fast_prelude_records(
  tr : @spec.RecordSpec,
  records : Array[@protocol.Record],
) -> Table? {
  if tr.filter is Some(_) || tr.unnest is None || tr.project.length() == 0 {
    return None
  }
  let unnest_expr = match tr.unnest {
    Some(e) => e
    None => return None
  }
  let unnest_ast = match parse_ast(unnest_expr) {
    Ok(n) => n
    Err(_) => return None
  }
  // The unnest source must be a direct payload path.
  let unnest_path = match ident_path(unnest_ast) {
    Some(p) if p.length() >= 2 && p[0] == "payload" => p
    _ => return None
  }
  let project_nodes = []
  for pair in tr.project {
    let (name, expr) = pair
    let node = match parse_ast(expr) {
      Ok(n) => n
      Err(_) => return None
    }
    project_nodes.push((node, name))
  }
  let key_node : @ast.AstNode? = match tr.key {
    None => None
    Some(expr) =>
      match parse_ast(expr) {
        Ok(n) => Some(n)
        Err(_) => return None
      }
  }
  let field_names : Array[String] = []
  for pair in tr.project {
    field_names.push(pair.0)
  }
  let columns : Array[Array[Json]] = []
  for _ in field_names {
    columns.push([])
  }
  let keys : Array[String] = []
  let key_bytes : Array[Bytes] = []
  let ts : Array[Int64] = []
  let headers : Array[Array[(Bytes, Bytes)]] = []
  for r in records {
    let text = @utf8.decode_lossy(r.value[0:r.value.length()])
    let doc = @json.parse(text) catch { _ => return None }
    let payload = match doc {
      Object(obj) => Json::object(obj)
      _ => return None
    }
    let items = match json_path_get(payload, unnest_path, 1) {
      Some(v) => v
      None => return None
    }
    let items = match items {
      Array(xs) => xs
      _ => return None
    }
    for item in items {
      for j, pair in project_nodes {
        let (node, _name) = pair
        let value = match prelude_eval(node, payload, Some(item)) {
          Some(v) => v
          None => return None
        }
        columns[j].push(value)
      }
      match key_node {
        None => {
          let k = @utf8.decode_lossy(r.key[0:r.key.length()])
          keys.push(k)
          key_bytes.push(r.key)
        }
        Some(node) =>
          match prelude_eval(node, payload, Some(item)) {
            Some(String(s)) => {
              keys.push(s)
              key_bytes.push(@utf8.encode(s))
            }
            _ => return None
          }
      }
      ts.push(r.timestamp)
      headers.push(r.headers)
    }
  }
  table_of_json_columns(field_names, columns, keys, key_bytes, ts, headers)
}

///|
/// Attempts the fast prelude for a file reader. `None` means: use the
/// row-engine prelude.
fn try_fast_prelude(tr : @spec.RecordSpec, input_path : String) -> Table? {
  let bytes = match @fs.read_file(input_path) {
    Ok(b) => b
    Err(_) => return None
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  let records : Array[@protocol.Record] = []
  for raw in text.split("\n") {
    let line = raw.trim().to_owned()
    if line.length() == 0 {
      continue
    }
    records.push(@protocol.Record::{
      timestamp: 0L,
      key: b"",
      value: @utf8.encode(line),
      headers: [],
    })
  }
  try_fast_prelude_records(tr, records)
}
