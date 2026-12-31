// SPDX-License-Identifier: Apache-2.0
// Materializes the operator wasm modules embedded in the CLI binary (see
// tools/gen_embedded_operators.py) into a per-version cache directory.
//
// Why: `moon install dimon-83/moonflux/apps/moonflux` installs only the
// executable. A binary with no source checkout next to it can still run
// FlowSpec rules by extracting these built-in operators once into
// `$MOONFLUX_OPERATORS_CACHE` (or `$HOME/.moonflux/operators/<version>-<id>`).
// An explicit MOONFLUX_OPERATORS_DIR or a repository _build path still wins,
// so local development and release archives keep using their own artifacts.

///|
fn embedded_b64_value(ch : Char) -> Int32 {
  if ch >= 'A' && ch <= 'Z' {
    ch.to_int() - 65
  } else if ch >= 'a' && ch <= 'z' {
    ch.to_int() - 97 + 26
  } else if ch >= '0' && ch <= '9' {
    ch.to_int() - 48 + 52
  } else if ch == '+' {
    62
  } else if ch == '/' {
    63
  } else {
    -1
  }
}

///|
/// Decodes standard base64, ignoring whitespace/newlines (the generated
/// multi-line `#|` strings carry line breaks) and accepting padding.
fn decode_base64_ws(text : String) -> Result[Bytes, String] {
  let out = Buffer::Buffer()
  let mut acc = 0
  let mut n = 0
  for ch in text {
    if ch == '\n' || ch == '\r' || ch == ' ' || ch == '\t' {
      continue
    }
    if ch == '=' {
      break
    }
    let v = embedded_b64_value(ch)
    if v < 0 {
      return Err("invalid base64 character in embedded operator")
    }
    acc = (acc << 6) | v
    n = n + 1
    if n == 4 {
      out.write_byte(((acc >> 16) & 0xFF).to_byte())
      out.write_byte(((acc >> 8) & 0xFF).to_byte())
      out.write_byte((acc & 0xFF).to_byte())
      acc = 0
      n = 0
    }
  }
  if n == 2 {
    out.write_byte(((acc >> 4) & 0xFF).to_byte())
  } else if n == 3 {
    out.write_byte(((acc >> 10) & 0xFF).to_byte())
    out.write_byte(((acc >> 2) & 0xFF).to_byte())
  } else if n != 0 {
    return Err("truncated base64 payload in embedded operator")
  }
  Ok(out.to_bytes())
}

///|
/// The cache root: MOONFLUX_OPERATORS_CACHE if set, else $HOME/.moonflux/operators.
fn embedded_operators_cache_root() -> Result[String, String] {
  match @env.get_env_var("MOONFLUX_OPERATORS_CACHE") {
    Some(dir) if dir.length() > 0 => Ok(dir)
    _ =>
      match @env.get_env_var("HOME") {
        Some(home) if home.length() > 0 => Ok("\{home}/.moonflux/operators")
        _ =>
          Err(
            "cannot locate embedded operator cache: set MOONFLUX_OPERATORS_CACHE or HOME",
          )
      }
  }
}

///|
/// Extracts every embedded operator into a version+content-addressed cache
/// directory (idempotent; atomic per-file write via temp + rename) and returns
/// the directory that has the `<pkg>/<artifact>` layout MOONFLUX_OPERATORS_DIR
/// expects.
fn embedded_operators_dir() -> Result[String, String] {
  let root = match embedded_operators_cache_root() {
    Ok(r) => r
    Err(e) => return Err(e)
  }
  let dir = "\{root}/\{MOONFLUX_VERSION}-\{embedded_operators_id}"
  for pair in embedded_operators {
    let (rel, b64) = pair
    let path = "\{dir}/\{rel}"
    match @fs.exists(path) {
      Ok(true) => continue
      _ => ()
    }
    let bytes = match decode_base64_ws(b64) {
      Ok(b) => b
      Err(e) => return Err(e)
    }
    let parent = match path.rev_split_once("/") {
      Some((p, _)) => p.to_owned()
      None => dir
    }
    match @fs.mkdirs(parent) {
      Ok(_) => ()
      Err(e) => return Err("mkdir \{parent}: \{e}")
    }
    let tmp = "\{path}.tmp-\{runner_pid()}"
    match @fs.write_file(tmp, bytes) {
      Ok(_) => ()
      Err(e) => return Err("write \{tmp}: \{e}")
    }
    match @fs.rename(tmp, path) {
      Ok(_) => ()
      Err(e) => return Err("rename \{tmp} -> \{path}: \{e}")
    }
  }
  Ok(dir)
}
