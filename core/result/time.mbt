// SPDX-License-Identifier: Apache-2.0
// core/result: pure ISO-8601 timestamp parsing (port of the shared
// apps/operator-sdk/iso8601.mbt helper into the kernel so Result Bus can
// derive `event_time` from a business field without depending on an app).
//
// Parsing a date is computation, not a clock read; no timezone database and no
// clock are used. A fixed offset (`Z`, `+HH:MM`, `-HHMM`) is pure arithmetic
// and is accepted; a bare local timestamp or named zone needs data the kernel
// does not carry and is refused.

///|
/// Days between 1970-01-01 and `y-m-d` (Howard Hinnant's civil-days
/// algorithm). Pure integer arithmetic.
fn days_from_civil(y : Int32, m : Int32, d : Int32) -> Int64 {
  let y2 = if m <= 2 { y - 1 } else { y }
  let era = (if y2 >= 0 { y2 } else { y2 - 399 }) / 400
  let yoe = y2 - era * 400
  let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy
  (era * 146097 + doe - 719468).to_int64()
}

///|
fn days_in_month(y : Int32, m : Int32) -> Int32 {
  match m {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31
    4 | 6 | 9 | 11 => 30
    2 => if y % 4 == 0 && (y % 100 != 0 || y % 400 == 0) { 29 } else { 28 }
    _ => 0
  }
}

///|
/// One character of a string as a code point, for the ASCII-level checks a
/// timestamp parser needs.
fn char_u(text : String, at : Int32) -> UInt32 {
  text.unsafe_charcode_at(at).to_uint()
}

///|
fn is_digit_u(c : UInt32) -> Bool {
  c >= '0'.to_uint() && c <= '9'.to_uint()
}

///|
fn digits_at(text : String, at : Int32, count : Int32) -> Int32? {
  if at + count > text.length() {
    return None
  }
  let mut value = 0
  for k in 0..<count {
    let ch = char_u(text, at + k)
    if !is_digit_u(ch) {
      return None
    }
    value = value * 10 + (ch - '0'.to_uint()).to_int()
  }
  Some(value)
}

///|
/// `YYYY-MM-DDTHH:MM:SS[.fff](Z|±HH:MM)` -> epoch milliseconds. An offset is
/// required; fractional seconds accept any number of digits (beyond
/// milliseconds the extra digits are validated and then truncated). Pure
/// computation; used for `event_time_field` with format `iso8601`.
pub fn parse_iso8601_ms(text : String) -> Result[Int64, String] {
  if text.length() < 20 {
    return Err("iso8601 timestamps look like 2024-03-14T16:12:10.493Z")
  }
  let year = match digits_at(text, 0, 4) {
    Some(v) => v
    None => return Err("iso8601 year is not four digits")
  }
  if char_u(text, 4) != '-'.to_uint() || char_u(text, 7) != '-'.to_uint() {
    return Err("iso8601 date is not YYYY-MM-DD")
  }
  let month = match digits_at(text, 5, 2) {
    Some(v) => v
    None => return Err("iso8601 month is not two digits")
  }
  let day = match digits_at(text, 8, 2) {
    Some(v) => v
    None => return Err("iso8601 day is not two digits")
  }
  let sep = char_u(text, 10)
  if sep != 'T'.to_uint() && sep != 't'.to_uint() && sep != ' '.to_uint() {
    return Err("iso8601 date and time must be separated by T")
  }
  if char_u(text, 13) != ':'.to_uint() || char_u(text, 16) != ':'.to_uint() {
    return Err("iso8601 time is not HH:MM:SS")
  }
  let hour = match digits_at(text, 11, 2) {
    Some(v) => v
    None => return Err("iso8601 hour is not two digits")
  }
  let minute = match digits_at(text, 14, 2) {
    Some(v) => v
    None => return Err("iso8601 minute is not two digits")
  }
  let second = match digits_at(text, 17, 2) {
    Some(v) => v
    None => return Err("iso8601 second is not two digits")
  }
  if month < 1 || month > 12 {
    return Err("iso8601 month is out of range")
  }
  if day < 1 || day > days_in_month(year, month) {
    return Err("iso8601 day is out of range for that month")
  }
  if hour > 23 || minute > 59 || second > 59 {
    return Err("iso8601 time is out of range (no leap seconds)")
  }
  // optional fractional seconds, then the mandatory Z / offset
  let mut at = 19
  let mut millis = 0L
  if at < text.length() && char_u(text, at) == '.'.to_uint() {
    at = at + 1
    let mut digits = 0
    while at < text.length() && digits < 3 {
      let ch = char_u(text, at)
      if !is_digit_u(ch) {
        break
      }
      millis = millis * 10L + (ch - '0'.to_uint()).to_int64()
      digits = digits + 1
      at = at + 1
    }
    if digits == 0 {
      return Err("iso8601 fractional seconds have no digits")
    }
    // "1" means 100ms, "12" means 120ms, "123" means 123ms
    while digits < 3 {
      millis = millis * 10L
      digits = digits + 1
    }
    // Beyond milliseconds, truncate after validating that the rest are digits
    // (microsecond-precision feeds stay readable; non-digit junk is refused).
    while at < text.length() && is_digit_u(char_u(text, at)) {
      at = at + 1
    }
  }
  let mut offset_ms = 0L
  if at < text.length() && char_u(text, at) == 'Z'.to_uint() {
    at = at + 1
  } else if at < text.length() &&
    (char_u(text, at) == '+'.to_uint() || char_u(text, at) == '-'.to_uint()) {
    let sign = if char_u(text, at) == '-'.to_uint() { -1L } else { 1L }
    at = at + 1
    let off_hour = match digits_at(text, at, 2) {
      Some(v) => v
      None => return Err("iso8601 offset needs two hour digits")
    }
    at = at + 2
    let mut off_min = 0
    if at < text.length() && char_u(text, at) == ':'.to_uint() {
      at = at + 1
    }
    if at < text.length() && is_digit_u(char_u(text, at)) {
      off_min = match digits_at(text, at, 2) {
        Some(v) => v
        None => return Err("iso8601 offset needs two minute digits")
      }
      at = at + 2
    }
    if off_hour > 23 || off_min > 59 {
      return Err("iso8601 offset is out of range")
    }
    offset_ms = sign *
      (off_hour.to_int64() * 3600000L + off_min.to_int64() * 60000L)
  } else {
    return Err("iso8601 timestamps need Z or a fixed +HH:MM offset")
  }
  if at != text.length() {
    return Err("trailing characters after the iso8601 timestamp")
  }
  let days = days_from_civil(year, month, day)
  Ok(
    days * 86400000L +
    hour.to_int64() * 3600000L +
    minute.to_int64() * 60000L +
    second.to_int64() * 1000L +
    millis -
    offset_ms,
  )
}
