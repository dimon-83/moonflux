// SPDX-License-Identifier: Apache-2.0
// Typed column table for the columnar-batch prototype.

///|
priv enum Col {
  Num(Array[Double], Array[Bool])
  Str(Array[String])
}

///|
priv struct Table {
  n : Int32
  names : Array[String]
  cols : Array[Col]
  keys : Array[String]
}

///|
fn table_col_index(t : Table, name : String) -> Int32 {
  for i, n in t.names {
    if n == name {
      return i
    }
  }
  -1
}

///|
fn table_num(
  t : Table,
  name : String,
) -> Result[(Array[Double], Array[Bool]), String] {
  let idx = table_col_index(t, name)
  if idx < 0 {
    return Err("field '\{name}' is missing")
  }
  match t.cols[idx] {
    Num(v, ok) => Ok((v, ok))
    Str(_) => Err("field '\{name}' is a string, numeric expression required")
  }
}

///|
fn append_num_col(
  t : Table,
  alias : String,
  vals : Array[Double],
  valid : Array[Bool],
) -> Unit {
  t.names.push(alias)
  t.cols.push(Col::Num(vals, valid))
}

///|
fn append_str_col(t : Table, alias : String, vals : Array[String]) -> Unit {
  t.names.push(alias)
  t.cols.push(Col::Str(vals))
}

///|
fn compact_table(t : Table, keep : Array[Int32]) -> Table {
  let n = keep.length()
  let cols : Array[Col] = []
  for col in t.cols {
    match col {
      Num(v, ok) => {
        let nv : Array[Double] = Array::make(n, 0.0)
        let nok : Array[Bool] = Array::make(n, false)
        for j, src in keep {
          nv[j] = v[src]
          nok[j] = ok[src]
        }
        cols.push(Col::Num(nv, nok))
      }
      Str(s) => {
        let ns : Array[String] = Array::make(n, "")
        for j, src in keep {
          ns[j] = s[src]
        }
        cols.push(Col::Str(ns))
      }
    }
  }
  let keys : Array[String] = Array::make(n, "")
  for j, src in keep {
    keys[j] = t.keys[src]
  }
  Table::{ n, names: t.names, cols, keys, }
}

///|
fn json_to_num_pair(v : Json) -> Result[(Double, Bool), String] {
  match v {
    Number(n, ..) => Ok((n, true))
    Null => Ok((0.0, false))
    _ => Err("expected a numeric or null value")
  }
}

///|
/// Converts prelude records (JSON objects) into a table. Column order comes
/// from the first record; later records must provide numeric/string/null
/// values (the supported columnar subset).
fn table_of_records(records : Array[@protocol.Record]) -> Result[Table, String] {
  let n = records.length()
  if n == 0 {
    return Ok(Table::{ n: 0, names: [], cols: [], keys: [], })
  }
  let maps : Array[Map[String, Json]] = []
  let names : Array[String] = []
  for i, r in records {
    let text = @utf8.decode_lossy(r.value[0:r.value.length()])
    let doc = @json.parse(text[0:text.length()]) catch {
      e => return Err("prelude record \{i} is not JSON: \{e}")
    }
    let obj = match doc {
      Object(o) => o
      _ => return Err("prelude record \{i} is not a JSON object")
    }
    if i == 0 {
      for pair in obj {
        names.push(pair.0)
      }
    }
    maps.push(obj)
  }
  let cols : Array[Col] = []
  for name in names {
    let mut kind = 0 // 0 unknown/null-only, 1 numeric, 2 string
    for obj in maps {
      match obj.get(name) {
        Some(Number(_, ..)) => if kind == 0 { kind = 1 }
        Some(String(_)) => if kind == 0 { kind = 2 }
        _ => ()
      }
    }
    if kind == 2 {
      let arr : Array[String] = Array::make(n, "")
      for i, obj in maps {
        match obj.get(name) {
          Some(String(s)) => arr[i] = s
          Some(Null) | None => ()
          _ => return Err("column '\{name}' mixes strings with other values")
        }
      }
      cols.push(Col::Str(arr))
    } else {
      let vals : Array[Double] = Array::make(n, 0.0)
      let ok : Array[Bool] = Array::make(n, false)
      for i, obj in maps {
        match obj.get(name) {
          Some(v) =>
            match json_to_num_pair(v) {
              Ok((x, good)) => {
                vals[i] = x
                ok[i] = good
              }
              Err(e) => return Err("column '\{name}': \{e}")
            }
          None => ()
        }
      }
      cols.push(Col::Num(vals, ok))
    }
  }
  let keys : Array[String] = Array::make(n, "")
  for i, r in records {
    keys[i] = @utf8.decode_lossy(r.key[0:r.key.length()])
  }
  Ok(Table::{ n, names, cols, keys, })
}
