// SPDX-License-Identifier: Apache-2.0
// Kernels for the offline columnar batch mode.
//
// The first mbel-record of a supported pipeline may unnest the raw input
// (`run_prelude`, which uses the row engine once); everything after it runs
// over typed columns. Builtin configs are parsed by the same pure logic
// packages the row engine uses, and rolling aggregates call the shared
// scalar kernel in apps/operator-aggregate-logic/rolling.mbt.

///|
fn json_default(has_default : Bool, v : Json) -> Result[(Double, Bool), String] {
  if !has_default {
    return Ok((0.0, false))
  }
  match v {
    Number(n, ..) => Ok((n, true))
    Null => Ok((0.0, false))
    _ => Err("lag default must be numeric or null")
  }
}

///|
/// Splits a builtin id (`std.aggregate` / `std.aggregate@1.0.0`) and accepts
/// only the 1.0.0 version of the operators this mode implements.
fn base_operator(id : String) -> Result[String, String] {
  match id.split_once("@") {
    Some((base, version)) =>
      if version == "1.0.0" {
        Ok(base.to_owned())
      } else {
        Err("builtin operator '\{id}': batch mode supports only version 1.0.0")
      }
    None => Ok(id)
  }
}

///|
/// Validates a builtin operator + config against the batch subset. Called
/// before the input is read so unsupported configurations fail without
/// producing an output file.
fn validate_builtin(op_id : String, config : String) -> Result[Unit, String] {
  let base = match base_operator(op_id) {
    Ok(b) => b
    Err(e) => return Err(e)
  }
  let bytes = @utf8.encode(config)
  match base {
    "std.aggregate" => {
      let cfg = match @agg_logic.aggregate_parse_config(bytes) {
        Ok(c) => c
        Err(e) => return Err("std.aggregate config: \{e}")
      }
      if cfg.window != "count" {
        return Err(
          "std.aggregate window '\{cfg.window}' is not supported in columnar batch mode (count only)",
        )
      }
      if cfg.late != "reject" {
        return Err(
          "std.aggregate late='\{cfg.late}' is not supported in columnar batch mode (late=reject only)",
        )
      }
      Ok(())
    }
    "std.analytic" => {
      let cfg = match @an_logic.analytic_parse_config(bytes) {
        Ok(c) => c
        Err(e) => return Err("std.analytic config: \{e}")
      }
      if cfg.key_ttl_ms > 0L {
        return Err(
          "std.analytic key_ttl_ms is not supported in columnar batch mode; use pipeline run with the row engine",
        )
      }
      for spec in cfg.columns {
        if spec.op != "lag" && spec.op != "acc_sum" {
          return Err(
            "std.analytic op '\{spec.op}' (alias \{spec.alias}) is not supported in columnar batch mode (lag/acc_sum only)",
          )
        }
        if spec.op == "lag" {
          if spec.ignore_null {
            return Err(
              "std.analytic lag ignore_null=true (alias \{spec.alias}) is not supported in columnar batch mode",
            )
          }
          match json_default(spec.has_default, spec.default_value) {
            Ok(_) => ()
            Err(e) => return Err("std.analytic '\{spec.alias}': \{e}")
          }
        }
      }
      Ok(())
    }
    "std.timeseries" => {
      let cfg = match @ts_logic.timeseries_parse_config(bytes) {
        Ok(c) => c
        Err(e) => return Err("std.timeseries config: \{e}")
      }
      for spec in cfg.columns {
        if spec.op != "ewma" {
          return Err(
            "std.timeseries op '\{spec.op}' (alias \{spec.alias}) is not supported in columnar batch mode (ewma only)",
          )
        }
        if spec.has_half_life {
          return Err(
            "std.timeseries half_life_ms (alias \{spec.alias}) is not supported in columnar batch mode (alpha ewma only)",
          )
        }
      }
      Ok(())
    }
    base =>
      Err(
        "builtin operator '\{base}' is not supported in columnar batch mode (std.aggregate, std.analytic and std.timeseries only)",
      )
  }
}

///|
fn apply_builtin(
  t : Table,
  op_id : String,
  config : String,
) -> Result[Table, String] {
  let base = match base_operator(op_id) {
    Ok(b) => b
    Err(e) => return Err(e)
  }
  let bytes = @utf8.encode(config)
  match base {
    "std.aggregate" => {
      let cfg = match @agg_logic.aggregate_parse_config(bytes) {
        Ok(c) => c
        Err(e) => return Err("std.aggregate config: \{e}")
      }
      apply_aggregate(t, cfg)
    }
    "std.analytic" => {
      let cfg = match @an_logic.analytic_parse_config(bytes) {
        Ok(c) => c
        Err(e) => return Err("std.analytic config: \{e}")
      }
      apply_analytic(t, cfg)
    }
    "std.timeseries" => {
      let cfg = match @ts_logic.timeseries_parse_config(bytes) {
        Ok(c) => c
        Err(e) => return Err("std.timeseries config: \{e}")
      }
      apply_timeseries(t, cfg)
    }
    base =>
      Err("builtin operator '\{base}' is not supported in columnar batch mode")
  }
}

///|
/// Runs the initial mbel-record (unnest/project/filter/key) through the row
/// engine and turns its records into a typed table. This is the only place
/// the row engine runs in batch mode.
fn run_prelude(
  tr : @spec.RecordSpec,
  input_path : String,
) -> Result[Table, String] {
  // Speculative columnar fast path; None falls back to the row engine below,
  // which remains the semantic authority for every prelude shape.
  match try_fast_prelude(tr, input_path) {
    Some(t) => return Ok(t)
    None => ()
  }
  let funcs : Array[@transform.RuleFunction] = []
  let rt = match
    @transform.compile_record(tr.filter, tr.project, tr.unnest, tr.key, funcs) {
    Ok(r) => r
    Err(e) => return Err("prelude compile: \{e}")
  }
  let bytes = match @fs.read_file(input_path) {
    Ok(b) => b
    Err(e) => return Err("read \{input_path}: \{e}")
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  let records : Array[@protocol.Record] = []
  for raw in text.split("\n") {
    let line = raw.trim().to_owned()
    if line.length() > 0 {
      records.push(@protocol.Record::{
        timestamp: 0L,
        key: b"",
        value: @utf8.encode(line),
        headers: [],
      })
    }
  }
  if records.length() == 0 {
    return Ok(Table::{
      n: 0,
      names: [],
      cols: [],
      keys: [],
      key_bytes: [],
      ts: [],
      headers: [],
    })
  }
  let out : Array[@protocol.Record] = []
  for r in records {
    match @transform.apply_record(rt, r) {
      Ok(rows) =>
        for row in rows {
          out.push(row)
        }
      Err(e) => return Err("prelude: \{e}")
    }
  }
  table_of_records(out)
}

///|
/// Columnar mbel-record: filter, constant/string key, and scalar project.
/// Unnest is only supported in the initial prelude.
fn apply_record_transform(
  t : Table,
  tr : @spec.RecordSpec,
) -> Result[Table, String] {
  match tr.unnest {
    None => ()
    Some(_) => return Err("unnest is only supported in the initial prelude")
  }
  let mut cur = t
  match tr.filter {
    Some(expr) => {
      let node = match parse_ast(expr) {
        Ok(n) => n
        Err(e) => return Err("filter: \{e}")
      }
      if !expr_is_boolean(node) {
        return Err(
          "filter: columnar batch mode requires a boolean comparison/ternary expression",
        )
      }
      let prog = match compile_numeric_ast(cur, node) {
        Ok(p) => p
        Err(e) => return Err("filter: \{e}")
      }
      let (v, ok) = match eval_program_all(prog, cur) {
        Ok(x) => x
        Err(e) => return Err("filter: \{e}")
      }
      let keep : Array[Int32] = []
      for i in 0..<cur.n {
        if ok[i] && v[i] != 0.0 {
          keep.push(i)
        }
      }
      cur = compact_table(cur, keep)
    }
    None => ()
  }
  let new_keys : Array[String] = match tr.key {
    Some(expr) =>
      match eval_key_expr(cur, expr) {
        Ok(k) => k
        Err(e) => return Err("key: \{e}")
      }
    None => cur.keys
  }
  let new_key_bytes : Array[Bytes] = match tr.key {
    Some(_) => {
      let out : Array[Bytes] = []
      for k in new_keys {
        out.push(@utf8.encode(k))
      }
      out
    }
    None => cur.key_bytes
  }
  if tr.project.length() == 0 {
    return Ok(Table::{
      n: cur.n,
      names: cur.names,
      cols: cur.cols,
      keys: new_keys,
      key_bytes: new_key_bytes,
      ts: cur.ts,
      headers: cur.headers,
    })
  }
  let names : Array[String] = []
  let cols : Array[Col] = []
  for pair in tr.project {
    let (name, expr) = pair
    let node = match parse_ast(expr) {
      Ok(n) => n
      Err(e) => return Err("project.\{name}: \{e}")
    }
    let mut done = false
    match node.node_type {
      @ast.LiteralNode =>
        match node.value {
          @ast.StrVal(s) => {
            names.push(name)
            cols.push(Col::Str(Array::make(cur.n, s)))
            done = true
          }
          _ => ()
        }
      @ast.IdentifierNode =>
        match payload_field_of(node) {
          Some(fld) => {
            let idx = table_col_index(cur, fld)
            if idx >= 0 {
              match cur.cols[idx] {
                Str(arr) => {
                  names.push(name)
                  cols.push(Col::Str(arr.copy()))
                  done = true
                }
                Arr(arr) => {
                  names.push(name)
                  cols.push(Col::Arr(arr.copy()))
                  done = true
                }
                Num(_, _) => ()
              }
            }
          }
          None => ()
        }
      _ => ()
    }
    if !done {
      if expr_is_boolean(node) {
        return Err(
          "project.\{name}: boolean values are not supported in columnar batch mode",
        )
      }
      match compile_numeric_ast(cur, node) {
        Ok(prog) => {
          let (v, ok) = match eval_program_all(prog, cur) {
            Ok(x) => x
            Err(e) => return Err("project.\{name}: \{e}")
          }
          names.push(name)
          cols.push(Col::Num(v, ok))
        }
        Err(scalar_err) =>
          // The scalar stack machine refuses let bindings, array slices and
          // the expr aggregate calls; try the array/higher-order evaluator
          // before reporting the expression unsupported.
          match array_expr_column(cur, node) {
            Ok(col) => {
              names.push(name)
              cols.push(col)
            }
            Err(array_err) =>
              return Err(
                "project.\{name}: \{scalar_err} (array expression: \{array_err})",
              )
          }
      }
    }
  }
  Ok(Table::{
    n: cur.n,
    names,
    cols,
    keys: new_keys,
    key_bytes: new_key_bytes,
    ts: cur.ts,
    headers: cur.headers,
  })
}

///|
fn key_groups(t : Table) -> Map[String, Array[Int32]] {
  let groups : Map[String, Array[Int32]] = {}
  for i in 0..<t.n {
    let k = t.keys[i]
    match groups.get(k) {
      Some(rows) => rows.push(i)
      None => groups[k] = [i]
    }
  }
  groups
}

///|
/// std.analytic subset: lag (ignore_null=false) and acc_sum, grouped by key.
fn apply_analytic(
  t : Table,
  cfg : @an_logic.AnalyticConfig,
) -> Result[Table, String] {
  let groups = key_groups(t)
  for spec in cfg.columns {
    if spec.fields.length() == 0 {
      return Err("analytic column '\{spec.alias}' has no field")
    }
    let field = spec.fields[0]
    let (v, ok) = match table_num(t, field) {
      Ok(x) => x
      Err(e) => return Err("analytic '\{spec.alias}': \{e}")
    }
    let out_v : Array[Double] = Array::make(t.n, 0.0)
    let out_ok : Array[Bool] = Array::make(t.n, false)
    match spec.op {
      "lag" => {
        if spec.ignore_null {
          return Err(
            "analytic lag ignore_null=true is not supported in columnar batch mode",
          )
        }
        let (def_v, def_ok) = match
          json_default(spec.has_default, spec.default_value) {
          Ok(x) => x
          Err(e) => return Err("analytic '\{spec.alias}': \{e}")
        }
        let offset = spec.offset.to_int()
        for k in groups.keys() {
          let rows = groups[k]
          let hv : Array[Double] = []
          let hok : Array[Bool] = []
          for idx in rows {
            let n = hv.length()
            let at = n - offset
            if at >= 0 {
              out_v[idx] = hv[at]
              out_ok[idx] = hok[at]
            } else {
              out_v[idx] = def_v
              out_ok[idx] = def_ok
            }
            hv.push(v[idx])
            hok.push(ok[idx])
            while hv.length() > offset {
              let _ = hv.remove(0)
              let _ = hok.remove(0)
            }
          }
        }
      }
      "acc_sum" =>
        for k in groups.keys() {
          let rows = groups[k]
          let mut sum = 0.0
          let mut has = false
          for idx in rows {
            if ok[idx] {
              sum += v[idx]
              has = true
            }
            out_v[idx] = sum
            out_ok[idx] = has
          }
        }
      op =>
        return Err(
          "analytic op '\{op}' is not supported in columnar batch mode",
        )
    }
    append_num_col(t, spec.alias, out_v, out_ok)
  }
  Ok(t)
}

///|
/// std.timeseries subset: per-key ewma with alpha (first sample = value).
fn apply_timeseries(
  t : Table,
  cfg : @ts_logic.TsConfig,
) -> Result[Table, String] {
  let groups = key_groups(t)
  for spec in cfg.columns {
    if spec.op != "ewma" {
      return Err(
        "timeseries op '\{spec.op}' is not supported in columnar batch mode",
      )
    }
    if spec.has_half_life {
      return Err(
        "timeseries half_life ewma is not supported in columnar batch mode",
      )
    }
    let (v, ok) = match table_num(t, spec.field) {
      Ok(x) => x
      Err(e) => return Err("timeseries '\{spec.alias}': \{e}")
    }
    let out_v : Array[Double] = Array::make(t.n, 0.0)
    let out_ok : Array[Bool] = Array::make(t.n, false)
    let one_minus = 1.0 - spec.alpha
    for k in groups.keys() {
      let rows = groups[k]
      let mut has = false
      let mut prev = 0.0
      for idx in rows {
        if ok[idx] {
          let x = v[idx]
          if !has {
            out_v[idx] = x
            out_ok[idx] = true
            prev = x
            has = true
          } else {
            let next = spec.alpha * x + one_minus * prev
            out_v[idx] = next
            out_ok[idx] = true
            prev = next
          }
        }
      }
    }
    append_num_col(t, spec.alias, out_v, out_ok)
  }
  Ok(t)
}

///|
/// Per-key state for the count-window aggregate: sequence number and the
/// retained row indices (oldest first).
priv struct AggState {
  mut seq : Int64
  rows : Array[Int32]
}

///|
fn aggregate_value_from_rows(
  agg : @agg_logic.AggSpec,
  rows : Array[Int32],
  field_v : Array[Array[Double]],
  field_ok : Array[Array[Bool]],
  scratch : Array[Double],
) -> Result[(Double, Bool), String] {
  let rows_len = rows.length()
  let want = if agg.span > 0L && agg.span < rows_len.to_int64() {
    agg.span.to_int()
  } else {
    rows_len
  }
  let start = rows_len - want
  if agg.op == "count" && agg.field_idx < 0 {
    return Ok((want.to_double(), true))
  }
  let idx = agg.field_idx.to_int()
  if idx < 0 || idx >= field_v.length() {
    return Err("aggregate '\{agg.alias}' has an invalid field index")
  }
  if agg.op == "last_value" {
    // The last numeric value in the selected span; a backward scan avoids
    // materializing the whole window for the common `last_value` case.
    let mut ri = rows_len - 1
    while ri >= start {
      let row = rows[ri]
      if field_ok[idx][row] {
        return Ok((field_v[idx][row], true))
      }
      ri -= 1
    }
    return Ok((0.0, false))
  }
  let mut n = 0
  let mut ri = start
  while ri < rows_len {
    let row = rows[ri]
    if field_ok[idx][row] {
      scratch[n] = field_v[idx][row]
      n += 1
    }
    ri += 1
  }
  Ok(@agg_logic.rolling_scalar_value(agg.op, scratch, 0, n, agg.p, agg.offset))
}

///|
/// Collects the numeric values of one field over the selected rows, in
/// arrival order, skipping nulls — the row engine's `collect` semantics for a
/// count window. `span` selects the most recent rows, exactly like the scalar
/// helper above.
fn aggregate_array_from_rows(
  agg : @agg_logic.AggSpec,
  rows : Array[Int32],
  field_v : Array[Array[Double]],
  field_ok : Array[Array[Bool]],
) -> Result[Array[Double], String] {
  let rows_len = rows.length()
  let want = if agg.span > 0L && agg.span < rows_len.to_int64() {
    agg.span.to_int()
  } else {
    rows_len
  }
  let start = rows_len - want
  let idx = agg.field_idx.to_int()
  if idx < 0 || idx >= field_v.length() {
    return Err("aggregate '\{agg.alias}' has an invalid field index")
  }
  let out : Array[Double] = []
  let mut ri = start
  while ri < rows_len {
    let row = rows[ri]
    if field_ok[idx][row] {
      out.push(field_v[idx][row])
    }
    ri += 1
  }
  Ok(out)
}

///|
/// std.aggregate count-window subset: scalar rolling columns for every output
/// alias. Emits one row per qualifying count window, grouped by key; keys and
/// output order follow the input row order. Arithmetic comes from the shared
/// rolling scalar kernel (same function the row engine uses).
fn apply_aggregate(
  t : Table,
  cfg : @agg_logic.AggConfig,
) -> Result[Table, String] {
  if cfg.window != "count" {
    return Err(
      "std.aggregate window '\{cfg.window}' is not supported in columnar batch mode (count only)",
    )
  }
  if cfg.late != "reject" {
    return Err(
      "std.aggregate late='\{cfg.late}' is not supported in columnar batch mode (late=reject only)",
    )
  }
  let field_v : Array[Array[Double]] = []
  let field_ok : Array[Array[Bool]] = []
  for f in cfg.fields {
    let (v, ok) = match table_num(t, f) {
      Ok(x) => x
      Err(e) => return Err("aggregate field '\{f}': \{e}")
    }
    field_v.push(v)
    field_ok.push(ok)
  }
  let scratch : Array[Double] = Array::make(cfg.count_size.to_int(), 0.0)
  let states : Map[String, AggState] = {}
  let ws_v : Array[Double] = []
  let we_v : Array[Double] = []
  let groups_out : Array[String] = []
  let keys_out : Array[String] = []
  let key_bytes_out : Array[Bytes] = []
  let ts_out : Array[Int64] = []
  let headers_out : Array[Array[(Bytes, Bytes)]] = []
  let agg_v : Array[Array[Double]] = []
  let agg_ok : Array[Array[Bool]] = []
  let agg_arr : Array[Array[Array[Double]]] = []
  for _ in cfg.aggregates {
    agg_v.push([])
    agg_ok.push([])
    agg_arr.push([])
  }
  for i in 0..<t.n {
    let k = t.keys[i]
    let st = match states.get(k) {
      Some(s) => s
      None => {
        let s = AggState::{ seq: 0L, rows: [], }
        states[k] = s
        s
      }
    }
    st.seq += 1L
    st.rows.push(i)
    while st.rows.length().to_int64() > cfg.count_size {
      let _ = st.rows.remove(0)
    }
    if st.seq >= cfg.count_size && st.seq % cfg.count_interval == 0L {
      let start = st.seq - cfg.count_size
      ws_v.push(start.to_double())
      we_v.push(st.seq.to_double())
      groups_out.push(k)
      keys_out.push("\{k}@\{start}")
      key_bytes_out.push(@utf8.encode("\{k}@\{start}"))
      ts_out.push(t.ts[i])
      headers_out.push(t.headers[i])
      for j, agg in cfg.aggregates {
        if agg.op == "collect" {
          let arr = match
            aggregate_array_from_rows(agg, st.rows, field_v, field_ok) {
            Ok(x) => x
            Err(e) => return Err(e)
          }
          agg_arr[j].push(arr)
        } else {
          let (val, ok) = match
            aggregate_value_from_rows(agg, st.rows, field_v, field_ok, scratch) {
            Ok(x) => x
            Err(e) => return Err(e)
          }
          agg_v[j].push(val)
          agg_ok[j].push(ok)
        }
      }
    }
  }
  let out_n = ws_v.length()
  let ws_ok : Array[Bool] = Array::make(out_n, true)
  let we_ok : Array[Bool] = Array::make(out_n, true)
  let names : Array[String] = ["window_start", "window_end", "group"]
  let cols : Array[Col] = [
    Col::Num(ws_v, ws_ok),
    Col::Num(we_v, we_ok),
    Col::Str(groups_out),
  ]
  for j, agg in cfg.aggregates {
    names.push(agg.alias)
    if agg.op == "collect" {
      cols.push(Col::Arr(agg_arr[j]))
    } else {
      cols.push(Col::Num(agg_v[j], agg_ok[j]))
    }
  }
  Ok(Table::{
    n: out_n,
    names,
    cols,
    keys: keys_out,
    key_bytes: key_bytes_out,
    ts: ts_out,
    headers: headers_out,
  })
}

///|
/// Serializes the final table as JSONL in column order and writes it once.
/// Numeric formatting goes through Double::to_string; `fsync` is the caller's
/// explicit durability choice (default durable; batch `--no-fsync` skips only
/// the explicit F_FULLFSYNC barrier, never the write itself).
fn write_jsonl_table(
  t : Table,
  path : String,
  fsync : Bool,
) -> Result[Int32, String] {
  let prefixes : Array[String] = []
  for i, name in t.names {
    let q = Json::string(name).stringify()
    prefixes.push((if i == 0 { "{" } else { "," }) + q + ":")
  }
  let sb = StringBuilder::new()
  for row in 0..<t.n {
    for j, prefix in prefixes {
      sb.write_string(prefix)
      match t.cols[j] {
        Num(v, ok) =>
          if ok[row] {
            sb.write_string(v[row].to_string())
          } else {
            sb.write_string("null")
          }
        Str(s) => sb.write_string(Json::string(s[row]).stringify())
        Arr(a) => {
          sb.write_string("[")
          let row_arr = a[row]
          for k, x in row_arr {
            if k > 0 {
              sb.write_string(",")
            }
            if x != x || x == 1.0 / 0.0 || x == -1.0 / 0.0 {
              return Err(
                "columnar batch cannot emit a non-finite number as JSON",
              )
            }
            sb.write_string(x.to_string())
          }
          sb.write_string("]")
        }
      }
    }
    sb.write_string("}\n")
  }
  let bytes = @utf8.encode(sb.to_string())
  if fsync {
    match @fs.write_file(path, bytes) {
      Ok(_) => Ok(t.n)
      Err(e) => Err("write \{path}: \{e}")
    }
  } else {
    let f = match @fs.File::open_write_or_create(path) {
      Ok(f) => f
      Err(e) => return Err("write \{path}: \{e}")
    }
    let n = match f.write_all(bytes) {
      Ok(n) => n
      Err(e) => {
        let _ = f.close()
        return Err("write \{path}: \{e}")
      }
    }
    let _ = f.close()
    if n != bytes.length() {
      Err("write \{path}: short write")
    } else {
      Ok(t.n)
    }
  }
}
