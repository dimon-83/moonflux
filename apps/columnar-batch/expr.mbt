// SPDX-License-Identifier: Apache-2.0
// Scalar expression compiler and stack machine for offline columnar batch mode.
//
// Expressions are parsed with mbel's own standard-dialect front end (the
// same surface the row engine uses), then compiled to a small numeric stack
// program over column loads so the columnar path does not build @ast.Value
// objects per row. Supported subset: payload.<numeric field> loads, numeric
// literals, + - * / comparisons, ternary, unary -, and abs/sqrt/max/min.
// String fields are handled only as direct project pass-throughs.

///|
const STACK_LIMIT : Int32 = 128

///|
priv enum Code {
  CVal(Double, Bool)
  Load(Int32)
  Add
  Sub
  Mul
  Div
  Gt
  Ge
  Lt
  Le
  Eq
  Ne
  Neg
  Abs
  Sqrt
  Max(Int32)
  Min(Int32)
  JmpIfFalse(Int32)
  Jmp(Int32)
}

///|
priv struct Program {
  code : Array[Code]
  vals_cols : Array[Array[Double]]
  ok_cols : Array[Array[Bool]]
}

///|
priv struct Compiler {
  table : Table
  code : Array[Code]
}

///|
fn emit(c : Compiler, code : Code) -> Unit {
  c.code.push(code)
}

///|
/// Static shape check for boolean expressions accepted by the columnar
/// filter. A comparison or a ternary whose branches are boolean is boolean;
/// numeric expressions are not silently treated as predicates.
fn expr_is_boolean(ast : @ast.AstNode) -> Bool {
  match ast.node_type {
    @ast.LiteralNode =>
      match ast.value {
        @ast.BoolVal(_) => true
        _ => false
      }
    @ast.BinaryExpressionNode =>
      match ast.operator {
        ">" | ">=" | "<" | "<=" | "==" | "!=" => true
        _ => false
      }
    @ast.ConditionalExpressionNode =>
      match (ast.consequent, ast.alternate) {
        (Some(c), Some(a)) => expr_is_boolean(c) && expr_is_boolean(a)
        _ => false
      }
    _ => false
  }
}

///|
fn payload_field_of(ast : @ast.AstNode) -> String? {
  match ast.node_type {
    @ast.IdentifierNode => {
      if ast.relative {
        return None
      }
      match ast.from {
        Some(root) =>
          match root.node_type {
            @ast.IdentifierNode =>
              if root.ident_name == "payload" &&
                root.from is None &&
                !root.relative {
                Some(ast.ident_name)
              } else {
                None
              }
            _ => None
          }
        None => None
      }
    }
    _ => None
  }
}

///|
fn numeric_col_index(t : Table, name : String) -> Result[Int32, String] {
  let idx = table_col_index(t, name)
  if idx < 0 {
    return Err("unknown field payload.\{name}")
  }
  match t.cols[idx] {
    Num(_, _) => Ok(idx)
    Str(_) => Err("field payload.\{name} is a string in a numeric expression")
    Arr(_) =>
      Err("field payload.\{name} is an array in a numeric scalar expression")
  }
}

///|
fn compile_node(c : Compiler, ast : @ast.AstNode) -> Result[Unit, String] {
  match ast.node_type {
    @ast.LiteralNode =>
      match ast.value {
        @ast.NumVal(n) => {
          emit(c, CVal(n, true))
          Ok(())
        }
        @ast.IntVal(n) => {
          emit(c, CVal(n.to_double(), true))
          Ok(())
        }
        @ast.BoolVal(b) => {
          emit(c, CVal(if b { 1.0 } else { 0.0 }, true))
          Ok(())
        }
        @ast.NullVal | @ast.UndefVal => {
          emit(c, CVal(0.0, false))
          Ok(())
        }
        _ => Err("unsupported literal in numeric expression")
      }
    @ast.IdentifierNode =>
      match payload_field_of(ast) {
        Some(name) =>
          match numeric_col_index(c.table, name) {
            Ok(idx) => {
              emit(c, Load(idx))
              Ok(())
            }
            Err(e) => Err(e)
          }
        None => Err("only payload.<field> references are supported")
      }
    @ast.BinaryExpressionNode => {
      let left = match ast.left {
        Some(x) => x
        None => return Err("binary expression has no left operand")
      }
      let right = match ast.right {
        Some(x) => x
        None => return Err("binary expression has no right operand")
      }
      match compile_node(c, left) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
      match compile_node(c, right) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
      match ast.operator {
        "+" => emit(c, Add)
        "-" => emit(c, Sub)
        "*" => emit(c, Mul)
        "/" => emit(c, Div)
        ">" => emit(c, Gt)
        ">=" => emit(c, Ge)
        "<" => emit(c, Lt)
        "<=" => emit(c, Le)
        "==" => emit(c, Eq)
        "!=" => emit(c, Ne)
        op => return Err("unsupported binary operator '\{op}'")
      }
      Ok(())
    }
    @ast.UnaryExpressionNode => {
      let right = match ast.right {
        Some(x) => x
        None => return Err("unary expression has no operand")
      }
      match compile_node(c, right) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
      match ast.operator {
        "-" => {
          emit(c, Neg)
          Ok(())
        }
        _ => Err("unsupported unary operator '\{ast.operator}'")
      }
    }
    @ast.ConditionalExpressionNode => {
      let cond = match ast.cond_test {
        Some(x) => x
        None => return Err("conditional has no test expression")
      }
      match compile_node(c, cond) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
      emit(c, JmpIfFalse(0))
      let jf = c.code.length() - 1
      match ast.consequent {
        Some(node) =>
          match compile_node(c, node) {
            Ok(_) => ()
            Err(e) => return Err(e)
          }
        None => emit(c, CVal(0.0, false))
      }
      emit(c, Jmp(0))
      let jend = c.code.length() - 1
      c.code[jf] = JmpIfFalse(c.code.length())
      match ast.alternate {
        Some(node) =>
          match compile_node(c, node) {
            Ok(_) => ()
            Err(e) => return Err(e)
          }
        None => emit(c, CVal(0.0, false))
      }
      c.code[jend] = Jmp(c.code.length())
      Ok(())
    }
    @ast.FunctionCallNode => {
      let name = ast.func_name
      let argc = ast.args.length()
      for a in ast.args {
        match compile_node(c, a) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
      }
      match name {
        "abs" =>
          if argc == 1 {
            emit(c, Abs)
            Ok(())
          } else {
            Err("abs expects 1 argument")
          }
        "sqrt" =>
          if argc == 1 {
            emit(c, Sqrt)
            Ok(())
          } else {
            Err("sqrt expects 1 argument")
          }
        "max" =>
          if argc >= 1 {
            if argc > 1 {
              emit(c, Max(argc))
            }
            Ok(())
          } else {
            Err("max expects at least 1 argument")
          }
        "min" =>
          if argc >= 1 {
            if argc > 1 {
              emit(c, Min(argc))
            }
            Ok(())
          } else {
            Err("min expects at least 1 argument")
          }
        _ => Err("unsupported function '\{name}' in numeric expression")
      }
    }
    @ast.SequenceNode | @ast.VariableDeclaratorNode =>
      Err(
        "let/sequence expressions are not supported in the columnar batch mode",
      )
    @ast.PointerNode | @ast.SliceNode | @ast.FilterExpressionNode =>
      Err(
        "array/predicate expressions are not supported in the columnar batch mode",
      )
    @ast.ArrayLiteralNode | @ast.ObjectLiteralNode =>
      Err("container literals are not supported in the columnar batch mode")
  }
}

///|
fn parse_ast(source : String) -> Result[@ast.AstNode, String] {
  let ast = @mexpr.compile_expr_limited(source, 0) catch {
    @evaluator.EvalErr(msg) => return Err("compile '\{source}': \{msg}")
  }
  match ast {
    Some(n) => Ok(n)
    None => Err("empty expression")
  }
}

///|
fn compile_numeric_ast(
  table : Table,
  node : @ast.AstNode,
) -> Result[Program, String] {
  let c = Compiler::{ table, code: [], }
  match compile_node(c, node) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let dummy_v : Array[Double] = []
  let dummy_ok : Array[Bool] = []
  let vals_cols : Array[Array[Double]] = []
  let ok_cols : Array[Array[Bool]] = []
  for col in table.cols {
    match col {
      Num(v, ok) => {
        vals_cols.push(v)
        ok_cols.push(ok)
      }
      Str(_) | Arr(_) => {
        vals_cols.push(dummy_v)
        ok_cols.push(dummy_ok)
      }
    }
  }
  Ok(Program::{ code: c.code, vals_cols, ok_cols, })
}

///|
fn compile_numeric(table : Table, source : String) -> Result[Program, String] {
  let node = match parse_ast(source) {
    Ok(n) => n
    Err(e) => return Err(e)
  }
  compile_numeric_ast(table, node)
}

///|
/// Evaluates a program over every row of `t`, returning a nullable numeric
/// column. The two stack arrays are allocated once and reused per row.
fn eval_program_all(
  p : Program,
  t : Table,
) -> Result[(Array[Double], Array[Bool]), String] {
  let n = t.n
  let out_v : Array[Double] = Array::make(n, 0.0)
  let out_ok : Array[Bool] = Array::make(n, false)
  let sv : Array[Double] = Array::make(STACK_LIMIT, 0.0)
  let sok : Array[Bool] = Array::make(STACK_LIMIT, false)
  let code = p.code
  let code_len = code.length()
  for row in 0..<n {
    let mut pc = 0
    let mut sp = 0
    while pc < code_len {
      match code[pc] {
        CVal(x, ok) => {
          if sp >= STACK_LIMIT {
            return Err("expression stack overflow")
          }
          sv[sp] = x
          sok[sp] = ok
          sp += 1
          pc += 1
        }
        Load(idx) => {
          if sp >= STACK_LIMIT {
            return Err("expression stack overflow")
          }
          sv[sp] = p.vals_cols[idx][row]
          sok[sp] = p.ok_cols[idx][row]
          sp += 1
          pc += 1
        }
        Add => {
          sp -= 1
          let ok = sok[sp - 1] && sok[sp]
          sv[sp - 1] = sv[sp - 1] + sv[sp]
          sok[sp - 1] = ok
          pc += 1
        }
        Sub => {
          sp -= 1
          let ok = sok[sp - 1] && sok[sp]
          sv[sp - 1] = sv[sp - 1] - sv[sp]
          sok[sp - 1] = ok
          pc += 1
        }
        Mul => {
          sp -= 1
          let ok = sok[sp - 1] && sok[sp]
          sv[sp - 1] = sv[sp - 1] * sv[sp]
          sok[sp - 1] = ok
          pc += 1
        }
        Div => {
          sp -= 1
          let ok = sok[sp - 1] && sok[sp]
          sv[sp - 1] = sv[sp - 1] / sv[sp]
          sok[sp - 1] = ok
          pc += 1
        }
        Gt => {
          sp -= 1
          let ok = sok[sp - 1] && sok[sp]
          sv[sp - 1] = if ok && sv[sp - 1] > sv[sp] { 1.0 } else { 0.0 }
          sok[sp - 1] = true
          pc += 1
        }
        Ge => {
          sp -= 1
          let ok = sok[sp - 1] && sok[sp]
          sv[sp - 1] = if ok && sv[sp - 1] >= sv[sp] { 1.0 } else { 0.0 }
          sok[sp - 1] = true
          pc += 1
        }
        Lt => {
          sp -= 1
          let ok = sok[sp - 1] && sok[sp]
          sv[sp - 1] = if ok && sv[sp - 1] < sv[sp] { 1.0 } else { 0.0 }
          sok[sp - 1] = true
          pc += 1
        }
        Le => {
          sp -= 1
          let ok = sok[sp - 1] && sok[sp]
          sv[sp - 1] = if ok && sv[sp - 1] <= sv[sp] { 1.0 } else { 0.0 }
          sok[sp - 1] = true
          pc += 1
        }
        Eq => {
          sp -= 1
          let a_ok = sok[sp - 1]
          let b_ok = sok[sp]
          let eq = if !a_ok || !b_ok {
            !a_ok && !b_ok
          } else {
            sv[sp - 1] == sv[sp]
          }
          sv[sp - 1] = if eq { 1.0 } else { 0.0 }
          sok[sp - 1] = true
          pc += 1
        }
        Ne => {
          sp -= 1
          let a_ok = sok[sp - 1]
          let b_ok = sok[sp]
          let eq = if !a_ok || !b_ok {
            !a_ok && !b_ok
          } else {
            sv[sp - 1] == sv[sp]
          }
          sv[sp - 1] = if eq { 0.0 } else { 1.0 }
          sok[sp - 1] = true
          pc += 1
        }
        Neg => {
          if sok[sp - 1] {
            sv[sp - 1] = -sv[sp - 1]
          }
          pc += 1
        }
        Abs => {
          if sok[sp - 1] && sv[sp - 1] < 0.0 {
            sv[sp - 1] = -sv[sp - 1]
          }
          pc += 1
        }
        Sqrt => {
          let v = sv[sp - 1]
          if sok[sp - 1] && v < 0.0 {
            return Err("sqrt of a negative number")
          }
          sv[sp - 1] = v.sqrt()
          pc += 1
        }
        Max(argc) => {
          let base = sp - argc
          let mut ok = true
          for i in 0..<argc {
            if !sok[base + i] {
              ok = false
            }
          }
          let mut best = sv[base]
          for i in 1..<argc {
            if sv[base + i] > best {
              best = sv[base + i]
            }
          }
          sv[base] = best
          sok[base] = ok
          sp = base + 1
          pc += 1
        }
        Min(argc) => {
          let base = sp - argc
          let mut ok = true
          for i in 0..<argc {
            if !sok[base + i] {
              ok = false
            }
          }
          let mut best = sv[base]
          for i in 1..<argc {
            if sv[base + i] < best {
              best = sv[base + i]
            }
          }
          sv[base] = best
          sok[base] = ok
          sp = base + 1
          pc += 1
        }
        JmpIfFalse(target) => {
          sp -= 1
          if !(sok[sp] && sv[sp] != 0.0) {
            pc = target
          } else {
            pc += 1
          }
        }
        Jmp(target) => pc = target
      }
    }
    if sp != 1 {
      return Err("expression produced \{sp} values")
    }
    out_v[row] = sv[0]
    out_ok[row] = sok[0]
  }
  Ok((out_v, out_ok))
}

///|
/// Key expressions in the supported subset are constant strings or direct
/// pass-through of a string payload field.
fn eval_key_expr(
  table : Table,
  source : String,
) -> Result[Array[String], String] {
  let ast = @mexpr.compile_expr_limited(source, 0) catch {
    @evaluator.EvalErr(msg) => return Err("compile key '\{source}': \{msg}")
  }
  let node = match ast {
    Some(n) => n
    None => return Err("empty key expression")
  }
  match node.node_type {
    @ast.LiteralNode =>
      match node.value {
        @ast.StrVal(s) => Ok(Array::make(table.n, s))
        _ => Err("key expression must evaluate to a string")
      }
    @ast.IdentifierNode =>
      match payload_field_of(node) {
        Some(name) => {
          let idx = table_col_index(table, name)
          if idx < 0 {
            return Err("unknown key field payload.\{name}")
          }
          match table.cols[idx] {
            Str(arr) => Ok(arr.copy())
            Num(_, _) | Arr(_) =>
              Err("key field payload.\{name} is not a string")
          }
        }
        None =>
          Err("key expression must be a string literal or payload.<string>")
      }
    _ => Err("key expression must be a string literal or payload.<string>")
  }
}
