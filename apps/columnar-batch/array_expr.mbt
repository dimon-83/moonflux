// SPDX-License-Identifier: Apache-2.0
// Array / higher-order expression evaluator for columnar record transforms.
//
// The scalar stack machine in expr.mbt handles the common numeric projection.
// The old collect-style factor chain needs one more layer: let bindings, array
// slices, constant indexing, and the expr-style aggregate calls (`mean`, `sum`,
// `max`, `min`, `map`, `count`, `findIndex`, ...) over `std.aggregate collect`
// array columns. This file compiles those expressions once per transform node
// and evaluates them over typed columns.
//
// Numeric values follow the columnar model (IEEE-754 double; integer-valued
// values are treated as typed integers within ±(2^53-1), matching mbel's JSON
// round trip). `+ - *` keep integer arity when both operands are integer-valued,
// `/` is always float, and `mean`/`sum`/`max`/`min` follow mbel's argument
// flattening and ordering. Anything outside the subset returns an error so the
// streaming host can fall back to the row mbel engine (the semantic authority).

///|
priv enum AVal {
  VInt(Int64)
  VNum(Double)
  VBool(Bool)
  VStr(String)
  VNull
  /// A numeric array view: base storage plus [start, end). Slices share the
  /// base and copy nothing; map/filter allocate a fresh base.
  VArr(Array[Double], Int32, Int32)
}

///|
priv enum AExpr {
  AInt(Int64)
  ANum(Double)
  ABool(Bool)
  AStr(String)
  ANull
  ALocal(Int32)
  ALoadNum(Int32)
  ALoadStr(Int32)
  ALoadArr(Int32)
  ASlice(AExpr, AExpr?, AExpr?)
  AIndex(AExpr, AExpr)
  ABin(String, AExpr, AExpr)
  AUn(String, AExpr)
  AIf(AExpr, AExpr, AExpr)
  ALet(Int32, AExpr, AExpr)
  ACall(String, Array[AExpr])
  AHg(String, AExpr, AExpr?)
  /// mean(map(list, pred)) with a float-safe scalar predicate: evaluated
  /// without building intermediate AVal or array objects. `slots` lists the
  /// local slots referenced by the predicate so the evaluator can verify they
  /// are float values before using the fast path.
  AMeanMapFast(AExpr, AExpr, SExpr, Array[Int32])
  APtrElem
  APtrIndex
}

///|
priv enum SExpr {
  SConst(Double)
  SElem
  SIdx
  SLocal(Int32)
  SBin(String, SExpr, SExpr)
  SUn(String, SExpr)
  SCall(String, SExpr)
}

///|
priv struct AProgram {
  nslots : Int32
  expr : AExpr
}

///|
priv struct ACompiler {
  table : Table
  mut next_slot : Int32
  env : Array[(String, Int32)]
}

///|
fn a_lookup(env : Array[(String, Int32)], name : String) -> Int32? {
  let mut i = env.length() - 1
  while i >= 0 {
    let (n, slot) = env[i]
    if n == name {
      return Some(slot)
    }
    i -= 1
  }
  None
}

///|
fn a_is_agg_func(name : String) -> Bool {
  name == "map" ||
  name == "filter" ||
  name == "count" ||
  name == "sum" ||
  name == "find" ||
  name == "findIndex" ||
  name == "findLast" ||
  name == "findLastIndex" ||
  name == "all" ||
  name == "any" ||
  name == "none" ||
  name == "one"
}

///|
fn ACompiler::compile(
  self : ACompiler,
  ast : @ast.AstNode,
) -> Result[AExpr, String] {
  match ast.node_type {
    @ast.LiteralNode =>
      match ast.value {
        @ast.IntVal(i) => Ok(AExpr::AInt(i))
        @ast.NumVal(d) => Ok(AExpr::ANum(d))
        @ast.BoolVal(b) => Ok(AExpr::ABool(b))
        @ast.StrVal(s) => Ok(AExpr::AStr(s))
        @ast.NullVal | @ast.UndefVal => Ok(AExpr::ANull)
        _ => Err("array expression: unsupported literal")
      }
    @ast.IdentifierNode =>
      match a_lookup(self.env, ast.ident_name) {
        Some(slot) =>
          if ast.from is None {
            Ok(AExpr::ALocal(slot))
          } else {
            Err(
              "array expression: unsupported qualified local '\{ast.ident_name}'",
            )
          }
        None =>
          match payload_field_of(ast) {
            Some(field) => {
              let idx = table_col_index(self.table, field)
              if idx < 0 {
                Err("unknown field payload.\{field}")
              } else {
                match self.table.cols[idx] {
                  Col::Num(_, _) => Ok(AExpr::ALoadNum(idx))
                  Col::Str(_) => Ok(AExpr::ALoadStr(idx))
                  Col::Arr(_) => Ok(AExpr::ALoadArr(idx))
                }
              }
            }
            None =>
              Err(
                "array expression: unsupported identifier '\{ast.ident_name}' (only payload.<field> and let-bound names)",
              )
          }
      }
    @ast.SliceNode => {
      let subject_ast = match ast.subject {
        Some(s) => s
        None => return Err("array expression: slice without a subject")
      }
      let subject = match self.compile(subject_ast) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let from = match ast.slice_from {
        Some(f) =>
          match self.compile(f) {
            Ok(v) => Some(v)
            Err(e) => return Err(e)
          }
        None => None
      }
      let to = match ast.slice_to {
        Some(t) =>
          match self.compile(t) {
            Ok(v) => Some(v)
            Err(e) => return Err(e)
          }
        None => None
      }
      Ok(AExpr::ASlice(subject, from, to))
    }
    @ast.FilterExpressionNode => {
      if ast.filter_relative {
        return Err(
          "array expression: bracket predicates items[.expr] are not supported by columnar mode",
        )
      }
      let subject_ast = match ast.subject {
        Some(s) => s
        None => return Err("array expression: index without a subject")
      }
      let filter_ast = match ast.filter_expr {
        Some(e) => e
        None =>
          return Err("array expression: index without an index expression")
      }
      let subject = match self.compile(subject_ast) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let index = match self.compile(filter_ast) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      Ok(AExpr::AIndex(subject, index))
    }
    @ast.BinaryExpressionNode => {
      let left_ast = match ast.left {
        Some(l) => l
        None =>
          return Err("array expression: binary operator without left operand")
      }
      let right_ast = match ast.right {
        Some(r) => r
        None =>
          return Err("array expression: binary operator without right operand")
      }
      let op = ast.operator
      match op {
        "+"
        | "-"
        | "*"
        | "/"
        | ">"
        | ">="
        | "<"
        | "<="
        | "=="
        | "!="
        | "&&"
        | "||" => ()
        _ =>
          return Err(
            "array expression: operator '\{op}' is not supported by columnar mode",
          )
      }
      let left = match self.compile(left_ast) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let right = match self.compile(right_ast) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      Ok(AExpr::ABin(op, left, right))
    }
    @ast.UnaryExpressionNode => {
      let right_ast = match ast.right {
        Some(r) => r
        None => return Err("array expression: unary operator without operand")
      }
      let op = ast.operator
      match op {
        "-" | "!" | "+" => ()
        _ =>
          return Err(
            "array expression: unary operator '\{op}' is not supported by columnar mode",
          )
      }
      let right = match self.compile(right_ast) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      Ok(AExpr::AUn(op, right))
    }
    @ast.ConditionalExpressionNode => {
      let cond_ast = match ast.cond_test {
        Some(c) => c
        None => return Err("array expression: conditional without condition")
      }
      let cons_ast = match ast.consequent {
        Some(c) => c
        None => return Err("array expression: conditional without consequent")
      }
      let alt_ast = match ast.alternate {
        Some(a) => a
        None => return Err("array expression: conditional without alternate")
      }
      let cond = match self.compile(cond_ast) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let cons = match self.compile(cons_ast) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let alt = match self.compile(alt_ast) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      Ok(AExpr::AIf(cond, cons, alt))
    }
    @ast.PointerNode =>
      match ast.ident_name {
        "#" => Ok(AExpr::APtrElem)
        "#index" => Ok(AExpr::APtrIndex)
        _ =>
          Err(
            "array expression: pointer '\{ast.ident_name}' is not supported by columnar mode",
          )
      }
    @ast.SequenceNode => self.compile_sequence(ast.args, 0)
    @ast.VariableDeclaratorNode =>
      Err("array expression: let binding outside a sequence")
    @ast.FunctionCallNode => {
      let name = ast.func_name
      // mean(map(list, float-safe predicate)): compile to an unboxed scalar
      // loop. The generic path remains the fallback when the predicate uses
      // integer-only arithmetic or anything outside the scalar subset.
      if name == "mean" && ast.args.length() == 1 {
        let m = ast.args[0]
        if m.node_type is @ast.FunctionCallNode &&
          m.func_name == "map" &&
          m.args.length() == 2 &&
          m.args[1].is_pred {
          let list = match self.compile(m.args[0]) {
            Ok(x) => x
            Err(e) => return Err(e)
          }
          let pred = match self.compile(m.args[1]) {
            Ok(x) => x
            Err(e) => return Err(e)
          }
          if a_floatish(pred) {
            match s_compile(pred) {
              Some(pair) =>
                return Ok(AExpr::AMeanMapFast(list, pred, pair.0, pair.1))
              None => ()
            }
          }
        }
      }
      if a_is_agg_func(name) {
        if ast.args.length() == 0 {
          return Err("array expression: \{name} needs an array argument")
        }
        let list = match self.compile(ast.args[0]) {
          Ok(v) => v
          Err(e) => return Err(e)
        }
        if ast.args.length() > 2 {
          return Err(
            "array expression: \{name} with more than two arguments is not supported by columnar mode",
          )
        }
        let pred : AExpr? = if ast.args.length() == 2 && ast.args[1].is_pred {
          let pe = match self.compile(ast.args[1]) {
            Ok(x) => x
            Err(e) => return Err(e)
          }
          Some(pe)
        } else {
          None
        }
        let needs_pred = name == "map" ||
          name == "filter" ||
          name == "find" ||
          name == "findIndex" ||
          name == "findLast" ||
          name == "findLastIndex" ||
          name == "all" ||
          name == "any" ||
          name == "none" ||
          name == "one"
        if needs_pred && pred is None {
          return Err(
            "array expression: \{name} requires a predicate in columnar mode",
          )
        }
        if name == "count" && pred is None {
          return Err(
            "array expression: count without a predicate is not supported by columnar mode",
          )
        }
        // sum without a predicate is the ordinary numeric sum (mbel aggregate path).
        Ok(AExpr::AHg(name, list, pred))
      } else {
        match name {
          "mean" | "max" | "min" | "abs" | "sqrt" => ()
          _ =>
            return Err(
              "array expression: function '\{name}' is not supported by columnar mode",
            )
        }
        let args : Array[AExpr] = []
        for a in ast.args {
          match self.compile(a) {
            Ok(x) => args.push(x)
            Err(e) => return Err(e)
          }
        }
        Ok(AExpr::ACall(name, args))
      }
    }
    _ => Err("array expression: unsupported node type in columnar mode")
  }
}

///|
fn ACompiler::compile_sequence(
  self : ACompiler,
  items : Array[@ast.AstNode],
  i : Int32,
) -> Result[AExpr, String] {
  if items.length() == 0 {
    return Err("array expression: empty sequence")
  }
  if i >= items.length() {
    return Err("array expression: sequence has no final expression")
  }
  let item = items[i]
  if i == items.length() - 1 {
    return self.compile(item)
  }
  if item.node_type is @ast.VariableDeclaratorNode {
    if item.args.length() != 1 {
      return Err("array expression: let binding needs exactly one value")
    }
    let value = match self.compile(item.args[0]) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let slot = self.next_slot
    self.next_slot += 1
    self.env.push((item.ident_name, slot))
    let rest = match self.compile_sequence(items, i + 1) {
      Ok(e) => e
      Err(e) => {
        let _ = self.env.pop()
        return Err(e)
      }
    }
    let _ = self.env.pop()
    Ok(AExpr::ALet(slot, value, rest))
  } else {
    Err(
      "array expression: only let bindings may precede the final expression in a sequence",
    )
  }
}

///|
fn AProgram::new(table : Table, ast : @ast.AstNode) -> Result[AProgram, String] {
  let c = ACompiler::{ table, next_slot: 0, env: [], }
  let expr = match c.compile(ast) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  Ok(AProgram::{ nslots: c.next_slot, expr, })
}

///|
fn a_num_val(d : Double) -> AVal {
  if d == d &&
    d - d == 0.0 &&
    d.floor() == d &&
    Double::abs(d) <= 9007199254740991.0 {
    AVal::VInt(d.to_int64())
  } else {
    AVal::VNum(d)
  }
}

///|
fn a_as_num(v : AVal, what : String) -> Result[Double, String] {
  match v {
    VInt(i) => Ok(i.to_double())
    VNum(d) => Ok(d)
    _ => Err("array expression: \{what} must be numeric")
  }
}

///|
fn a_as_int(v : AVal, what : String) -> Result[Int64, String] {
  match v {
    VInt(i) => Ok(i)
    VNum(d) =>
      if d == d && d.floor() == d {
        Ok(d.to_int64())
      } else {
        Err("array expression: \{what} must be an integer")
      }
    _ => Err("array expression: \{what} must be an integer")
  }
}

///|
fn a_truthy(v : AVal) -> Bool {
  match v {
    VBool(b) => b
    VInt(i) => i != 0L
    VNum(d) => d != 0.0 && d == d
    VStr(s) => s.length() > 0
    VNull => false
    VArr(_, s, e) => e > s
  }
}

///|
fn a_eq(a : AVal, b : AVal) -> Result[Bool, String] {
  match (a, b) {
    (VInt(x), VInt(y)) => Ok(x == y)
    (VNum(x), VNum(y)) => Ok(x == y)
    (VInt(x), VNum(y)) => Ok(x.to_double() == y)
    (VNum(x), VInt(y)) => Ok(x == y.to_double())
    (VBool(x), VBool(y)) => Ok(x == y)
    (VStr(x), VStr(y)) => Ok(x == y)
    (VNull, VNull) => Ok(true)
    (VNull, VInt(_)) | (VInt(_), VNull) => Ok(false)
    (VNull, VNum(_)) | (VNum(_), VNull) => Ok(false)
    _ => Err("array expression: unsupported equality operands")
  }
}

///|
fn a_cmp(a : AVal, b : AVal, op : String) -> Result[Bool, String] {
  let x = match a_as_num(a, "comparison operand") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let y = match a_as_num(b, "comparison operand") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  match op {
    ">" => Ok(x > y)
    ">=" => Ok(x >= y)
    "<" => Ok(x < y)
    "<=" => Ok(x <= y)
    _ => Err("array expression: unsupported comparison '\{op}'")
  }
}

///|
fn a_bin(op : String, a : AVal, b : AVal) -> Result[AVal, String] {
  match op {
    "+" | "-" | "*" =>
      match (a, b) {
        (VInt(x), VInt(y)) =>
          match op {
            "+" => Ok(AVal::VInt(x + y))
            "-" => Ok(AVal::VInt(x - y))
            _ => Ok(AVal::VInt(x * y))
          }
        _ => {
          let x = match a_as_num(a, "arithmetic operand") {
            Ok(v) => v
            Err(e) => return Err(e)
          }
          let y = match a_as_num(b, "arithmetic operand") {
            Ok(v) => v
            Err(e) => return Err(e)
          }
          match op {
            "+" => Ok(AVal::VNum(x + y))
            "-" => Ok(AVal::VNum(x - y))
            _ => Ok(AVal::VNum(x * y))
          }
        }
      }
    "/" => {
      let x = match a_as_num(a, "division operand") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let y = match a_as_num(b, "division operand") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      Ok(AVal::VNum(x / y))
    }
    ">" | ">=" | "<" | "<=" => {
      let r = match a_cmp(a, b, op) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      Ok(AVal::VBool(r))
    }
    "==" => {
      let r = match a_eq(a, b) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      Ok(AVal::VBool(r))
    }
    "!=" => {
      let r = match a_eq(a, b) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      Ok(AVal::VBool(!r))
    }
    "&&" =>
      if a_truthy(a) {
        Ok(AVal::VBool(a_truthy(b)))
      } else {
        Ok(AVal::VBool(false))
      }
    "||" =>
      if a_truthy(a) {
        Ok(AVal::VBool(true))
      } else {
        Ok(AVal::VBool(a_truthy(b)))
      }
    _ => Err("array expression: unsupported binary operator '\{op}'")
  }
}

///|
/// Flattens one level of array arguments into numeric values, preserving
/// argument order (mbel's `collect_numbers`).
fn a_flatten_nums(args : Array[AVal]) -> Result[Array[Double], String] {
  let out : Array[Double] = []
  for v in args {
    match v {
      VArr(base, s, e) => {
        let mut i = s
        while i < e {
          out.push(base[i])
          i += 1
        }
      }
      VInt(i) => out.push(i.to_double())
      VNum(d) => out.push(d)
      _ => return Err("array expression: expected numeric arguments")
    }
  }
  Ok(out)
}

///|
fn a_index(
  base : Array[Double],
  s : Int32,
  e : Int32,
  idx : AVal,
) -> Result[AVal, String] {
  let n = e - s
  let mut j = 0
  match idx {
    VInt(i) => {
      let jj = if i < 0L { n.to_int64() + i } else { i }
      if jj < 0L || jj >= n.to_int64() {
        return Err("array expression: array index out of range")
      }
      j = jj.to_int()
    }
    VNum(d) => {
      if d != d || d < 0.0 || d != d.floor() || d >= n.to_double() {
        return Err(
          "array expression: array index out of range or not an integer",
        )
      }
      j = d.to_int()
    }
    _ => return Err("array expression: array index must be numeric")
  }
  Ok(a_num_val(base[s + j]))
}

///|
fn a_slice(
  base : Array[Double],
  s : Int32,
  e : Int32,
  from : AVal?,
  to : AVal?,
) -> Result[AVal, String] {
  let n = e - s
  let f0 = match from {
    None => 0
    Some(VNull) => 0
    Some(v) => {
      let x = match a_as_int(v, "slice bound") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let mut y = if x < 0L { n.to_int64() + x } else { x }
      if y < 0L {
        y = 0L
      }
      if y > n.to_int64() {
        y = n.to_int64()
      }
      y.to_int()
    }
  }
  let t0 = match to {
    None => n
    Some(VNull) => n
    Some(v) => {
      let x = match a_as_int(v, "slice bound") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let mut y = if x < 0L { n.to_int64() + x } else { x }
      if y < 0L {
        y = 0L
      }
      if y > n.to_int64() {
        y = n.to_int64()
      }
      y.to_int()
    }
  }
  let start = if f0 > t0 { t0 } else { f0 }
  Ok(AVal::VArr(base, s + start, s + t0))
}

///|
/// mbel's `max`/`min`: one array argument flattens to its elements; several
/// arguments stay as a list. All-integer values keep integer arity, otherwise
/// values are compared as doubles (same rule as builtin/builtin.mbt).
fn a_minmax(args : Array[AVal], is_max : Bool) -> Result[AVal, String] {
  if args.length() == 0 {
    return Err("array expression: max/min needs at least one argument")
  }
  if args.length() == 1 {
    match args[0] {
      VArr(base, s, e) => {
        if e <= s {
          return Err("array expression: max/min of an empty array")
        }
        let mut all_int = true
        let mut i = s
        while i < e {
          if !(a_num_val(base[i]) is VInt(_)) {
            all_int = false
          }
          i += 1
        }
        if all_int {
          let mut best = match a_num_val(base[s]) {
            VInt(x) => x
            _ => 0L
          }
          let mut j = s + 1
          while j < e {
            match a_num_val(base[j]) {
              VInt(x) =>
                if is_max {
                  if x > best {
                    best = x
                  }
                } else if x < best {
                  best = x
                }
              _ => ()
            }
            j += 1
          }
          return Ok(AVal::VInt(best))
        } else {
          let mut best = base[s]
          let mut j = s + 1
          while j < e {
            let x = base[j]
            if is_max {
              if x > best {
                best = x
              }
            } else if x < best {
              best = x
            }
            j += 1
          }
          return Ok(AVal::VNum(best))
        }
      }
      _ => ()
    }
  }
  let mut all_int = true
  for v in args {
    if !(v is VInt(_)) {
      all_int = false
    }
  }
  if all_int {
    let mut best = match args[0] {
      VInt(x) => x
      _ => 0L
    }
    for v in args {
      match v {
        VInt(x) =>
          if is_max {
            if x > best {
              best = x
            }
          } else if x < best {
            best = x
          }
        _ => ()
      }
    }
    Ok(AVal::VInt(best))
  } else {
    let xs = match a_flatten_nums(args) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    if xs.length() == 0 {
      return Err("array expression: max/min of no numeric arguments")
    }
    let mut best = xs[0]
    for x in xs {
      if is_max {
        if x > best {
          best = x
        }
      } else if x < best {
        best = x
      }
    }
    Ok(AVal::VNum(best))
  }
}

///|
/// Sums a sequence of AVal with mbel's integer-preserving rule.
fn a_sum_values(vals : Array[AVal]) -> Result[AVal, String] {
  let mut ti = 0L
  let mut tf = 0.0
  let mut is_int = true
  for v in vals {
    match v {
      VInt(x) => if is_int { ti += x } else { tf += x.to_double() }
      VNum(d) => {
        if is_int {
          tf = ti.to_double()
          is_int = false
        }
        tf += d
      }
      _ => return Err("array expression: sum expects numeric values")
    }
  }
  if is_int {
    Ok(AVal::VInt(ti))
  } else {
    Ok(AVal::VNum(tf))
  }
}

///|
fn a_eval_elems(base : Array[Double], s : Int32, e : Int32) -> Array[AVal] {
  let out : Array[AVal] = []
  let mut i = s
  while i < e {
    out.push(a_num_val(base[i]))
    i += 1
  }
  out
}

///|
/// Whether a scalar predicate produces a float (or uses a let-bound value,
/// which the caller verifies is float at runtime). Only float-safe predicates
/// may use the unboxed SExpr path.
fn a_floatish(e : AExpr) -> Bool {
  match e {
    ANum(_) => true
    AInt(_) | APtrElem | APtrIndex | ANull | ABool(_) | AStr(_) => false
    ALocal(_) => true
    ABin(op, a, b) => op == "/" || a_floatish(a) || a_floatish(b)
    AUn(_, a) => a_floatish(a)
    AIf(c, a, b) => a_floatish(c) || a_floatish(a) || a_floatish(b)
    ALet(_, a, b) => a_floatish(a) || a_floatish(b)
    ACall(name, args) =>
      if name == "sqrt" {
        true
      } else {
        let mut hit = false
        for a in args {
          if a_floatish(a) {
            hit = true
          }
        }
        hit
      }
    _ => false
  }
}

///|
/// Compiles the numeric scalar subset used inside map predicates to an
/// unboxed double evaluator. Returns the expression plus the local slots it
/// reads.
fn s_compile(e : AExpr) -> (SExpr, Array[Int32])? {
  let slots : Array[Int32] = []
  match s_compile_into(e, slots) {
    Some(se) => Some((se, slots))
    None => None
  }
}

///|
fn s_compile_into(e : AExpr, slots : Array[Int32]) -> SExpr? {
  match e {
    ANum(d) => Some(SExpr::SConst(d))
    AInt(i) => Some(SExpr::SConst(i.to_double()))
    APtrElem => Some(SExpr::SElem)
    APtrIndex => Some(SExpr::SIdx)
    ALocal(slot) => {
      slots.push(slot)
      Some(SExpr::SLocal(slot))
    }
    ABin(op, a, b) =>
      if op == "+" || op == "-" || op == "*" || op == "/" {
        match (s_compile_into(a, slots), s_compile_into(b, slots)) {
          (Some(sa), Some(sb)) => Some(SExpr::SBin(op, sa, sb))
          _ => None
        }
      } else {
        None
      }
    AUn("-", a) =>
      match s_compile_into(a, slots) {
        Some(sa) => Some(SExpr::SUn("-", sa))
        None => None
      }
    ACall(name, args) =>
      if (name == "abs" || name == "sqrt") && args.length() == 1 {
        match s_compile_into(args[0], slots) {
          Some(sa) => Some(SExpr::SCall(name, sa))
          None => None
        }
      } else {
        None
      }
    _ => None
  }
}

///|
fn s_eval(
  e : SExpr,
  elem : Double,
  idx : Int32,
  locals : Array[AVal],
) -> Result[Double, String] {
  match e {
    SConst(d) => Ok(d)
    SElem => Ok(elem)
    SIdx => Ok(idx.to_double())
    SLocal(slot) =>
      match locals[slot.to_int()] {
        VNum(d) => Ok(d)
        VInt(i) => Ok(i.to_double())
        _ => Err("array expression: fast predicate local is not numeric")
      }
    SBin(op, a, b) => {
      let x = match s_eval(a, elem, idx, locals) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let y = match s_eval(b, elem, idx, locals) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      match op {
        "+" => Ok(x + y)
        "-" => Ok(x - y)
        "*" => Ok(x * y)
        "/" => Ok(x / y)
        _ => Err("array expression: unsupported fast predicate operator")
      }
    }
    SUn(_, a) => {
      let x = match s_eval(a, elem, idx, locals) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      Ok(-x)
    }
    SCall(name, a) => {
      let x = match s_eval(a, elem, idx, locals) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      if name == "abs" {
        Ok(if x < 0.0 { -x } else { x })
      } else if x < 0.0 {
        Err("array expression: sqrt of a negative number")
      } else {
        Ok(x.sqrt())
      }
    }
  }
}

///|
fn s_locals_are_floats(slots : Array[Int32], locals : Array[AVal]) -> Bool {
  for slot in slots {
    match locals[slot.to_int()] {
      VNum(_) => ()
      _ => return false
    }
  }
  true
}

///|
fn a_has_ptr_opt(o : AExpr?) -> Bool {
  match o {
    Some(x) => a_has_ptr(x)
    None => false
  }
}

///|
fn a_has_ptr(e : AExpr) -> Bool {
  match e {
    APtrElem | APtrIndex => true
    ASlice(a, b, c) => a_has_ptr(a) || a_has_ptr_opt(b) || a_has_ptr_opt(c)
    AIndex(a, b) => a_has_ptr(a) || a_has_ptr(b)
    ABin(_, a, b) => a_has_ptr(a) || a_has_ptr(b)
    AUn(_, a) => a_has_ptr(a)
    AIf(a, b, c) => a_has_ptr(a) || a_has_ptr(b) || a_has_ptr(c)
    ALet(_, a, b) => a_has_ptr(a) || a_has_ptr(b)
    ACall(_, xs) => {
      let mut hit = false
      for x in xs {
        if a_has_ptr(x) {
          hit = true
        }
      }
      hit
    }
    AHg(_, a, b) => a_has_ptr(a) || a_has_ptr_opt(b)
    AMeanMapFast(a, b, _, _) => a_has_ptr(a) || a_has_ptr(b)
    _ => false
  }
}

///|
fn a_ptr_cmp(
  op : String,
  ptr_left : Bool,
  elem : AVal,
  inv : AVal,
) -> Result[Bool, String] {
  let (a, b) = if ptr_left { (elem, inv) } else { (inv, elem) }
  match op {
    ">" | ">=" | "<" | "<=" => a_cmp(a, b, op)
    "==" => a_eq(a, b)
    "!=" => {
      let r = match a_eq(a, b) {
        Ok(x) => x
        Err(e) => return Err(e)
      }
      Ok(!r)
    }
    _ => Err("array expression: unsupported predicate comparison '\{op}'")
  }
}

///|
fn a_eval_pred(
  pred : AExpr,
  inv_op : String,
  inv_val : AVal?,
  ptr_left : Bool,
  elem : AVal,
  idx : Int32,
  t : Table,
  row : Int32,
  locals : Array[AVal],
) -> Result[Bool, String] {
  match inv_val {
    Some(inv) => a_ptr_cmp(inv_op, ptr_left, elem, inv)
    None => {
      let pv = match a_eval(pred, t, row, locals, Some(elem), idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      Ok(a_truthy(pv))
    }
  }
}

///|
fn a_eval(
  expr : AExpr,
  t : Table,
  row : Int32,
  locals : Array[AVal],
  elem : AVal?,
  idx : Int32,
) -> Result[AVal, String] {
  match expr {
    AInt(i) => Ok(AVal::VInt(i))
    ANum(d) => Ok(AVal::VNum(d))
    ABool(b) => Ok(AVal::VBool(b))
    AStr(s) => Ok(AVal::VStr(s))
    ANull => Ok(AVal::VNull)
    ALocal(slot) => {
      if slot < 0 || slot >= locals.length() {
        return Err("array expression: local slot out of range")
      }
      Ok(locals[slot.to_int()])
    }
    ALoadNum(ci) =>
      match t.cols[ci.to_int()] {
        Col::Num(v, ok) =>
          if ok[row] {
            Ok(a_num_val(v[row]))
          } else {
            Ok(AVal::VNull)
          }
        _ => Err("array expression: numeric column expected")
      }
    ALoadStr(ci) =>
      match t.cols[ci.to_int()] {
        Col::Str(v) => Ok(AVal::VStr(v[row]))
        _ => Err("array expression: string column expected")
      }
    ALoadArr(ci) =>
      match t.cols[ci.to_int()] {
        Col::Arr(v) => {
          let row_arr = v[row]
          Ok(AVal::VArr(row_arr, 0, row_arr.length()))
        }
        _ => Err("array expression: array column expected")
      }
    ASlice(subject, from, to) => {
      let sv = match a_eval(subject, t, row, locals, elem, idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      match sv {
        VArr(base, s, e) => {
          let fv = match from {
            Some(f) =>
              match a_eval(f, t, row, locals, elem, idx) {
                Ok(v) => Some(v)
                Err(e) => return Err(e)
              }
            None => None
          }
          let tv = match to {
            Some(x) =>
              match a_eval(x, t, row, locals, elem, idx) {
                Ok(v) => Some(v)
                Err(e) => return Err(e)
              }
            None => None
          }
          a_slice(base, s, e, fv, tv)
        }
        _ => Err("array expression: slice subject must be an array")
      }
    }
    AIndex(subject, index) => {
      let sv = match a_eval(subject, t, row, locals, elem, idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let iv = match a_eval(index, t, row, locals, elem, idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      match sv {
        VArr(base, s, e) => a_index(base, s, e, iv)
        _ => Err("array expression: index subject must be an array")
      }
    }
    ABin(op, left, right) => {
      let a = match a_eval(left, t, row, locals, elem, idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      // Short-circuit logical operators before evaluating the right side.
      if op == "&&" && !a_truthy(a) {
        return Ok(AVal::VBool(false))
      }
      if op == "||" && a_truthy(a) {
        return Ok(AVal::VBool(true))
      }
      let b = match a_eval(right, t, row, locals, elem, idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      a_bin(op, a, b)
    }
    AUn(op, right) => {
      let v = match a_eval(right, t, row, locals, elem, idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      match op {
        "-" =>
          match v {
            VInt(i) => Ok(AVal::VInt(-i))
            VNum(d) => Ok(AVal::VNum(-d))
            _ => Err("array expression: unary minus on non-numeric value")
          }
        "+" => {
          let d = match a_as_num(v, "unary plus") {
            Ok(x) => x
            Err(e) => return Err(e)
          }
          Ok(AVal::VNum(d))
        }
        "!" => Ok(AVal::VBool(!a_truthy(v)))
        _ => Err("array expression: unsupported unary operator '\{op}'")
      }
    }
    AIf(cond, cons, alt) => {
      let cv = match a_eval(cond, t, row, locals, elem, idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      if a_truthy(cv) {
        a_eval(cons, t, row, locals, elem, idx)
      } else {
        a_eval(alt, t, row, locals, elem, idx)
      }
    }
    ALet(slot, value, rest) => {
      let v = match a_eval(value, t, row, locals, elem, idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      locals[slot.to_int()] = v
      a_eval(rest, t, row, locals, elem, idx)
    }
    AMeanMapFast(list, pred, se, slots) => {
      let lv = match a_eval(list, t, row, locals, elem, idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      match lv {
        VArr(base, s, e) => {
          let n = e - s
          if n == 0 {
            return Err("array expression: mean: no arguments")
          }
          if s_locals_are_floats(slots, locals) {
            let mut sum = 0.0
            let mut i = 0
            while i < n {
              let d = match s_eval(se, base[s + i], i, locals) {
                Ok(v) => v
                Err(e) => return Err(e)
              }
              sum += d
              i += 1
            }
            Ok(AVal::VNum(sum / n.to_double()))
          } else {
            // Integer-only locals: mbel keeps integer arity, so use the
            // generic predicate evaluator rather than double math.
            let mut sum = 0.0
            let mut i = 0
            while i < n {
              let ev = a_num_val(base[s + i])
              let r = match a_eval(pred, t, row, locals, Some(ev), i) {
                Ok(x) => x
                Err(e) => return Err(e)
              }
              let d = match r {
                VInt(x) => x.to_double()
                VNum(d) => d
                _ =>
                  return Err(
                    "array expression: map predicate must return a number",
                  )
              }
              sum += d
              i += 1
            }
            Ok(AVal::VNum(sum / n.to_double()))
          }
        }
        _ =>
          return Err("array expression: mean: first argument must be an array")
      }
    }
    APtrElem =>
      match elem {
        Some(v) => Ok(v)
        None => Err("array expression: '#' used outside a predicate")
      }
    APtrIndex => Ok(AVal::VInt(idx.to_int64()))
    ACall(name, args) => {
      let vals : Array[AVal] = []
      for a in args {
        match a_eval(a, t, row, locals, elem, idx) {
          Ok(x) => vals.push(x)
          Err(e) => return Err(e)
        }
      }
      match name {
        "abs" => {
          if vals.length() != 1 {
            return Err("array expression: abs expects 1 argument")
          }
          match vals[0] {
            VInt(i) => Ok(AVal::VInt(if i < 0L { -i } else { i }))
            VNum(d) => Ok(AVal::VNum(if d < 0.0 { -d } else { d }))
            _ => Err("array expression: abs expects a numeric argument")
          }
        }
        "sqrt" => {
          if vals.length() != 1 {
            return Err("array expression: sqrt expects 1 argument")
          }
          let x = match a_as_num(vals[0], "sqrt argument") {
            Ok(v) => v
            Err(e) => return Err(e)
          }
          if x < 0.0 {
            return Err("array expression: sqrt of a negative number")
          }
          Ok(AVal::VNum(x.sqrt()))
        }
        "mean" => {
          // mean(map(arr, pred)): sum the mapped values in order without
          // materializing the intermediate array (same order and result).
          let mapped_list : AExpr? = match (args.length(), args[0]) {
            (1, AHg("map", list, Some(_))) => Some(list)
            _ => None
          }
          match mapped_list {
            Some(list) => {
              let lv = match a_eval(list, t, row, locals, elem, idx) {
                Ok(x) => x
                Err(e) => return Err(e)
              }
              let p = match args[0] {
                AHg(_, _, Some(pp)) => pp
                _ => return Err("array expression: mean: lost map predicate")
              }
              match lv {
                VArr(base, s, e) => {
                  let n = e - s
                  if n == 0 {
                    return Err("array expression: mean: no arguments")
                  }
                  let mut sum = 0.0
                  let mut i = 0
                  while i < n {
                    let ev = a_num_val(base[s + i])
                    let r = match a_eval(p, t, row, locals, Some(ev), i) {
                      Ok(x) => x
                      Err(e) => return Err(e)
                    }
                    let d = match r {
                      VInt(x) => x.to_double()
                      VNum(d) => d
                      _ =>
                        return Err(
                          "array expression: map predicate must return a number",
                        )
                    }
                    sum += d
                    i += 1
                  }
                  return Ok(AVal::VNum(sum / n.to_double()))
                }
                _ =>
                  return Err(
                    "array expression: mean: first argument must be an array",
                  )
              }
            }
            None => ()
          }
          let mut sum = 0.0
          let mut count = 0
          for v in vals {
            match v {
              VArr(base, s, e) => {
                let mut i = s
                while i < e {
                  sum += base[i]
                  count += 1
                  i += 1
                }
              }
              VInt(x) => {
                sum += x.to_double()
                count += 1
              }
              VNum(d) => {
                sum += d
                count += 1
              }
              _ => return Err("array expression: expected numeric arguments")
            }
          }
          if count == 0 {
            return Err("array expression: mean: no arguments")
          }
          Ok(AVal::VNum(sum / count.to_double()))
        }
        "max" => a_minmax(vals, true)
        "min" => a_minmax(vals, false)
        _ => Err("array expression: unsupported function '\{name}'")
      }
    }
    AHg(name, list_expr, pred) => {
      let lv = match a_eval(list_expr, t, row, locals, elem, idx) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let (base, s, e) = match lv {
        VArr(base, s, e) => (base, s, e)
        _ =>
          return Err(
            "array expression: \{name}: first argument must be an array",
          )
      }
      let n = e - s
      // If the predicate is `# <op> <invariant>` (or the mirror), evaluate the
      // invariant once per row instead of once per element. The aroon factors
      // use `findIndex(h, # == max(h))`; recomputing max(h) for every element
      // was the single largest cost in the old collect chain.
      let mut inv_op = ""
      let mut ptr_left = true
      let mut inv_val : AVal? = None
      match pred {
        Some(ABin(op, left, right)) =>
          match (left, right) {
            (APtrElem, _) =>
              if !a_has_ptr(right) {
                let iv = match a_eval(right, t, row, locals, elem, idx) {
                  Ok(x) => x
                  Err(e) => return Err(e)
                }
                inv_op = op
                ptr_left = true
                inv_val = Some(iv)
              }
            (_, APtrElem) =>
              if !a_has_ptr(left) {
                let iv = match a_eval(left, t, row, locals, elem, idx) {
                  Ok(x) => x
                  Err(e) => return Err(e)
                }
                inv_op = op
                ptr_left = false
                inv_val = Some(iv)
              }
            _ => ()
          }
        _ => ()
      }
      match name {
        "map" => {
          let p = match pred {
            Some(p) => p
            None => return Err("array expression: map requires a predicate")
          }
          let out : Array[Double] = Array::make(n, 0.0)
          let mut i = 0
          while i < n {
            let ev = a_num_val(base[s + i])
            let r = match a_eval(p, t, row, locals, Some(ev), i) {
              Ok(v) => v
              Err(e) => return Err(e)
            }
            match r {
              VInt(x) => out[i] = x.to_double()
              VNum(d) => out[i] = d
              _ =>
                return Err(
                  "array expression: map predicate must return a number",
                )
            }
            i += 1
          }
          Ok(AVal::VArr(out, 0, n))
        }
        "filter" => {
          let p = match pred {
            Some(p) => p
            None => return Err("array expression: filter requires a predicate")
          }
          let out : Array[Double] = []
          let mut i = 0
          while i < n {
            let ev = a_num_val(base[s + i])
            let pred_val = match
              a_eval_pred(p, inv_op, inv_val, ptr_left, ev, i, t, row, locals) {
              Ok(v) => v
              Err(e) => return Err(e)
            }
            if pred_val {
              out.push(base[s + i])
            }
            i += 1
          }
          Ok(AVal::VArr(out, 0, out.length()))
        }
        "count" => {
          let p = match pred {
            Some(p) => p
            None => return Err("array expression: count requires a predicate")
          }
          let mut c = 0
          let mut i = 0
          while i < n {
            let ev = a_num_val(base[s + i])
            let pred_val = match
              a_eval_pred(p, inv_op, inv_val, ptr_left, ev, i, t, row, locals) {
              Ok(v) => v
              Err(e) => return Err(e)
            }
            if pred_val {
              c += 1
            }
            i += 1
          }
          Ok(AVal::VInt(c.to_int64()))
        }
        "sum" => {
          let vals : Array[AVal] = []
          let mut i = 0
          while i < n {
            let ev = a_num_val(base[s + i])
            match pred {
              Some(p) =>
                match a_eval(p, t, row, locals, Some(ev), i) {
                  Ok(x) => vals.push(x)
                  Err(e) => return Err(e)
                }
              None => vals.push(ev)
            }
            i += 1
          }
          a_sum_values(vals)
        }
        "findIndex" => {
          let p = match pred {
            Some(p) => p
            None =>
              return Err("array expression: findIndex requires a predicate")
          }
          let mut i = 0
          while i < n {
            let ev = a_num_val(base[s + i])
            let pred_val = match
              a_eval_pred(p, inv_op, inv_val, ptr_left, ev, i, t, row, locals) {
              Ok(v) => v
              Err(e) => return Err(e)
            }
            if pred_val {
              return Ok(AVal::VInt(i.to_int64()))
            }
            i += 1
          }
          Ok(AVal::VNull)
        }
        "find" => {
          let p = match pred {
            Some(p) => p
            None => return Err("array expression: find requires a predicate")
          }
          let mut i = 0
          while i < n {
            let ev = a_num_val(base[s + i])
            let pred_val = match
              a_eval_pred(p, inv_op, inv_val, ptr_left, ev, i, t, row, locals) {
              Ok(v) => v
              Err(e) => return Err(e)
            }
            if pred_val {
              return Ok(ev)
            }
            i += 1
          }
          Ok(AVal::VNull)
        }
        "findLastIndex" => {
          let p = match pred {
            Some(p) => p
            None =>
              return Err("array expression: findLastIndex requires a predicate")
          }
          let mut i = n - 1
          while i >= 0 {
            let ev = a_num_val(base[s + i])
            let pred_val = match
              a_eval_pred(p, inv_op, inv_val, ptr_left, ev, i, t, row, locals) {
              Ok(v) => v
              Err(e) => return Err(e)
            }
            if pred_val {
              return Ok(AVal::VInt(i.to_int64()))
            }
            i -= 1
          }
          Ok(AVal::VNull)
        }
        "findLast" => {
          let p = match pred {
            Some(p) => p
            None =>
              return Err("array expression: findLast requires a predicate")
          }
          let mut i = n - 1
          while i >= 0 {
            let ev = a_num_val(base[s + i])
            let pred_val = match
              a_eval_pred(p, inv_op, inv_val, ptr_left, ev, i, t, row, locals) {
              Ok(v) => v
              Err(e) => return Err(e)
            }
            if pred_val {
              return Ok(ev)
            }
            i -= 1
          }
          Ok(AVal::VNull)
        }
        "all" | "any" | "none" | "one" => {
          let p = match pred {
            Some(p) => p
            None => return Err("array expression: predicate required")
          }
          let mut found = 0
          let mut i = 0
          while i < n {
            let ev = a_num_val(base[s + i])
            let pred_val = match
              a_eval_pred(p, inv_op, inv_val, ptr_left, ev, i, t, row, locals) {
              Ok(v) => v
              Err(e) => return Err(e)
            }
            if pred_val {
              found += 1
            }
            i += 1
          }
          let res = if name == "all" {
            found == n
          } else if name == "any" {
            found > 0
          } else if name == "none" {
            found == 0
          } else {
            found == 1
          }
          Ok(AVal::VBool(res))
        }
        _ =>
          Err(
            "array expression: aggregate '\{name}' is not supported by columnar mode",
          )
      }
    }
  }
}

///|
/// Compiles and evaluates one record expression over the whole table. Returns
/// a typed column: numeric (with nulls), string, or array-of-numbers. Boolean
/// results are refused (the existing project contract does not allow boolean
/// columns).
fn array_expr_column(t : Table, ast : @ast.AstNode) -> Result[Col, String] {
  let prog = match AProgram::new(t, ast) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if t.n == 0 {
    let empty_v : Array[Double] = []
    let empty_ok : Array[Bool] = []
    return Ok(Col::Num(empty_v, empty_ok))
  }
  let locals : Array[AVal] = Array::make(prog.nslots.to_int(), AVal::VNull)
  let results : Array[AVal] = []
  for row in 0..<t.n {
    let v = match a_eval(prog.expr, t, row, locals, None, 0) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    results.push(v)
  }
  let mut any_arr = false
  let mut any_bool = false
  let mut any_str = false
  let mut any_num = false
  for v in results {
    match v {
      VArr(_, _, _) => any_arr = true
      VBool(_) => any_bool = true
      VStr(_) => any_str = true
      VInt(_) | VNum(_) => any_num = true
      VNull => ()
    }
  }
  if any_bool {
    return Err(
      "boolean values are not supported in columnar project expressions",
    )
  }
  if any_arr {
    if any_num || any_str {
      return Err(
        "array expression: mixed array and scalar rows in one project column are not supported",
      )
    }
    let out : Array[Array[Double]] = []
    for v in results {
      match v {
        VArr(base, s, e) => {
          let arr : Array[Double] = []
          let mut i = s
          while i < e {
            arr.push(base[i])
            i += 1
          }
          out.push(arr)
        }
        _ => {
          let empty : Array[Double] = []
          out.push(empty)
        }
      }
    }
    return Ok(Col::Arr(out))
  }
  if any_str {
    if any_num {
      return Err(
        "array expression: mixed string and numeric rows in one project column are not supported",
      )
    }
    let out : Array[String] = []
    for v in results {
      match v {
        VStr(s) => out.push(s)
        _ => out.push("")
      }
    }
    return Ok(Col::Str(out))
  }
  let vals : Array[Double] = Array::make(t.n, 0.0)
  let ok : Array[Bool] = Array::make(t.n, false)
  for i, v in results {
    match v {
      VInt(x) => {
        vals[i] = x.to_double()
        ok[i] = true
      }
      VNum(d) => {
        vals[i] = d
        ok[i] = true
      }
      VNull => ()
      _ => ()
    }
  }
  Ok(Col::Num(vals, ok))
}
