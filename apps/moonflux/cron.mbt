// SPDX-License-Identifier: Apache-2.0
// Cron expressions for scheduled tasks (the task set's `schedule` field).
//
// This is deployment logic and lives in the host (apps/moonflux), never in core:
// the kernel stays clock-free. The only clock read is the `now_ms` argument
// the runner passes from @env.now(); parsing and matching are pure functions
// so they can be tested deterministically.
//
// Syntax: five fields — minute hour day-of-month month day-of-week — evaluated
// in UTC. Each field supports `*`, `*/step`, `a`, `a-b`, `a-b/step`, and comma
// separated lists. Day-of-week accepts 0-7 (0 and 7 are Sunday). When both
// day-of-month and day-of-week are restricted, a day matching either one
// matches (standard cron OR semantics). Seconds and aliases (@daily, ...) are
// deliberately not supported.

///|
struct CronExpr {
  minutes : Array[Bool]
  hours : Array[Bool]
  doms : Array[Bool]
  months : Array[Bool]
  dows : Array[Bool]
  dom_star : Bool
  dow_star : Bool
}

///|
fn cron_bools(n : Int32) -> Array[Bool] {
  let out : Array[Bool] = []
  for _ in 0..<n {
    out.push(false)
  }
  out
}

///|
fn cron_split(text : String, sep : String) -> Array[String] {
  let out : Array[String] = []
  for part in text.split(sep) {
    out.push(part.to_owned())
  }
  out
}

///|
fn cron_parse_int(
  text : String,
  lo : Int32,
  hi : Int32,
  name : String,
) -> Result[Int32, String] {
  if text.length() == 0 {
    return Err("cron \{name}: empty value")
  }
  for ch in text {
    if ch < '0' || ch > '9' {
      return Err("cron \{name}: \"\{text}\" is not a number")
    }
  }
  let n = match
    (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
    Ok(n) => n
    Err(_) => return Err("cron \{name}: \"\{text}\" is not a number")
  }
  if n < lo || n > hi {
    return Err("cron \{name}: \{n} is out of range \{lo}..\{hi}")
  }
  Ok(n)
}

///|
fn cron_parse_field(
  text : String,
  lo : Int32,
  hi : Int32,
  name : String,
) -> Result[Array[Bool], String] {
  let out = cron_bools(hi + 1)
  if text.length() == 0 {
    return Err("cron \{name}: empty field")
  }
  for item in cron_split(text, ",") {
    if item.length() == 0 {
      return Err("cron \{name}: empty list item")
    }
    let parts = cron_split(item, "/")
    if parts.length() > 2 {
      return Err("cron \{name}: too many '/' in \"\{item}\"")
    }
    let base = parts[0]
    let step = if parts.length() == 2 {
      let s = match
        (Ok(@string.parse_int(parts[1][0:parts[1].length()])) catch {
          e => Err(e)
        }) {
        Ok(n) => n
        Err(_) => return Err("cron \{name}: bad step \"\{parts[1]}\"")
      }
      if s < 1 {
        return Err("cron \{name}: step must be >= 1")
      }
      s
    } else {
      1
    }
    let (start, end) = if base == "*" {
      (lo, hi)
    } else if base.find("-") is Some(_) {
      let bounds = cron_split(base, "-")
      if bounds.length() != 2 {
        return Err("cron \{name}: bad range \"\{base}\"")
      }
      let a = match cron_parse_int(bounds[0], lo, hi, name) {
        Ok(n) => n
        Err(e) => return Err(e)
      }
      let mut b = match cron_parse_int(bounds[1], lo, hi, name) {
        Ok(n) => n
        Err(e) => return Err(e)
      }
      // day-of-week 7 is Sunday, same as 0
      if name == "day-of-week" && b == 7 {
        b = 7
      }
      if a > b {
        return Err("cron \{name}: range start > end in \"\{base}\"")
      }
      (a, b)
    } else {
      let a = match cron_parse_int(base, lo, hi, name) {
        Ok(n) => n
        Err(e) => return Err(e)
      }
      // `5/10` means "from 5 to the field maximum, every 10"
      if parts.length() == 2 {
        (a, hi)
      } else {
        (a, a)
      }
    }
    if base == "*" && parts.length() == 2 && step < 1 {
      return Err("cron \{name}: step must be >= 1")
    }
    let mut v = start
    while v <= end {
      out[v] = true
      v = v + step
    }
    // day-of-week 7 is an alias of Sunday (0)
    if name == "day-of-week" && out.length() > 7 && out[7] {
      out[0] = true
    }
  }
  Ok(out)
}

///|
/// Parses a five-field cron expression (UTC). Returns the reason by name on
/// any malformed field — callers reject at apply time instead of discovering
/// a typo on the first scheduled minute.
fn parse_cron(text : String) -> Result[CronExpr, String] {
  let fields = cron_split_ws(text)
  if fields.length() != 5 {
    return Err(
      "cron must have exactly 5 fields (minute hour day-of-month month day-of-week), got \{fields.length()}",
    )
  }
  let minutes = match cron_parse_field(fields[0], 0, 59, "minute") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let hours = match cron_parse_field(fields[1], 0, 23, "hour") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let doms = match cron_parse_field(fields[2], 1, 31, "day-of-month") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let months = match cron_parse_field(fields[3], 1, 12, "month") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let dows = match cron_parse_field(fields[4], 0, 7, "day-of-week") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let dom_star = fields[2] == "*"
  let dow_star = fields[4] == "*"
  Ok(CronExpr::{ minutes, hours, doms, months, dows, dom_star, dow_star, })
}

///|
/// Splits on spaces/tabs and drops empty items (so leading/trailing and
/// repeated whitespace do not change the field count).
fn cron_split_ws(text : String) -> Array[String] {
  let out : Array[String] = []
  for piece in text.split(" ") {
    for part in piece.split("\t") {
      if part.length() > 0 {
        out.push(part.to_owned())
      }
    }
  }
  out
}

///|
/// True when the expression fires at the minute containing `now_ms`
/// (UTC, minute granularity). The caller is responsible for firing only once
/// per minute.
fn cron_matches(expr : CronExpr, now_ms : Int64) -> Bool {
  let total_minutes = now_ms / 60000L
  let minute = (total_minutes % 60L).to_int()
  let hour = (total_minutes / 60L % 24L).to_int()
  let days = total_minutes / 1440L
  let (year, month, day, dow) = cron_civil_from_days(days)
  let _ = year
  if minute < 0 || minute >= expr.minutes.length() || !expr.minutes[minute] {
    return false
  }
  if hour < 0 || hour >= expr.hours.length() || !expr.hours[hour] {
    return false
  }
  if month < 1 || month > 12 || !expr.months[month] {
    return false
  }
  let dom_ok = day >= 1 && day < expr.doms.length() && expr.doms[day]
  let dow_ok = dow >= 0 && dow < expr.dows.length() && expr.dows[dow]
  if expr.dom_star && expr.dow_star {
    return true
  }
  if expr.dom_star {
    return dow_ok
  }
  if expr.dow_star {
    return dom_ok
  }
  dom_ok || dow_ok
}

///|
/// Civil UTC date from days since 1970-01-01 (Howard Hinnant's algorithm).
/// Used only by cron matching, so the month/day/weekday are all we need.
fn cron_civil_from_days(days : Int64) -> (Int64, Int32, Int32, Int32) {
  let z = days + 719468L
  let era = if z >= 0L { z / 146097L } else { (z - 146096L) / 146097L }
  let doe = z - era * 146097L
  let yoe = (doe - doe / 1460L + doe / 36524L - doe / 146096L) / 365L
  let y = yoe + era * 400L
  let doy = doe - (365L * yoe + yoe / 4L - yoe / 100L)
  let mp = (5L * doy + 2L) / 153L
  let d = doy - (153L * mp + 2L) / 5L + 1L
  let m = mp + (if mp < 10L { 3L } else { -9L })
  let year = y + (if m <= 2L { 1L } else { 0L })
  // 1970-01-01 was a Thursday; 0 = Sunday.
  let dow = ((days % 7L + 4L) % 7L + 7L) % 7L
  (year, m.to_int(), d.to_int(), dow.to_int())
}

///|
/// The current UTC minute number (minutes since the epoch). The runner keys
/// its "already fired / already skipped this minute" bookkeeping on this.
fn cron_minute_of(now_ms : Int64) -> Int64 {
  now_ms / 60000L
}

///|
/// Validates an optional task `schedule` value. Missing is fine (None);
/// a non-string or malformed expression is rejected by name.
fn validate_schedule_field(value : Json?) -> Result[String?, String] {
  match value {
    None => Ok(None)
    Some(String(expr)) =>
      match parse_cron(expr) {
        Ok(_) => Ok(Some(expr))
        Err(e) => Err("schedule: \{e}")
      }
    Some(_) => Err("schedule must be a cron string (5 fields, UTC)")
  }
}

///|
/// A scheduled task is one bounded run, so its sources must be able to finish
/// or drain. Sources that would never reach a bounded end are refused at
/// apply time, with the way forward named: stdin cannot be incremental, a
/// fixed `from` topic source has no durable progress (use a group source),
/// and MQTT/Kafka consumption has no start-position contract yet (bridge into
/// a topic and use a group source). Remote write paths construct task docs
/// without a spec, so this check runs where both are present.
fn validate_schedule_source(
  name : String,
  spec : @spec.PipelineSpec,
  schedule : String?,
) -> Result[Unit, String] {
  match schedule {
    None => Ok(())
    Some(_) => {
      match spec.source {
        @spec.StdinSource =>
          return Err(
            "scheduled task cannot use a stdin source: stdin has no incremental position",
          )
        @spec.MqttSource(_) =>
          return Err(
            "scheduled task cannot use an mqtt source: MQTT subscriptions have no start marker; bridge into a topic and use a group source",
          )
        @spec.KafkaSource(_) =>
          return Err(
            "scheduled task cannot use a kafka source: the kafka client has no consumer-group offsets yet; bridge into a topic and use a group source",
          )
        @spec.WsSource(_) =>
          return Err(
            "scheduled task cannot use a ws source: a WebSocket subscription has no bounded end; bridge into a topic and use a group source",
          )
        @spec.TopicSource(_, _) =>
          return Err(
            "scheduled task cannot use a fixed topic source (it has no durable progress); use {\"type\":\"group\"} so committed offsets are the marker",
          )
        @spec.HttpSource(_, interval_ms, _, _) =>
          if interval_ms > 0L {
            return Err(
              "scheduled task cannot use an http source with interval_ms > 0: a polling source never exhausts; use interval_ms 0 (one-shot GET)",
            )
          }
        @spec.HttpApiSource(api) =>
          if api.interval_ms > 0L {
            return Err(
              "scheduled task cannot use an http_api source with interval_ms > 0: a polling source never exhausts; use interval_ms 0 (one-shot pages)",
            )
          }
        _ => ()
      }
      for pair in spec.sources {
        let (extra, extra_spec) = pair
        match extra_spec {
          @spec.StdinSource
          | @spec.MqttSource(_)
          | @spec.KafkaSource(_)
          | @spec.WsSource(_)
          | @spec.TopicSource(_, _)
          | @spec.GroupSource(_, _) =>
            return Err(
              "scheduled task: extra source \{extra} must be a bounded connector (file/http); streaming extra sources are not supported",
            )
          @spec.HttpSource(_, interval_ms, _, _) =>
            if interval_ms > 0L {
              return Err(
                "scheduled task: extra source \{extra} is an http poller (interval_ms > 0); a scheduled run needs a one-shot source",
              )
            }
          @spec.HttpApiSource(api) =>
            if api.interval_ms > 0L {
              return Err(
                "scheduled task: extra source \{extra} is an http_api poller (interval_ms > 0); a scheduled run needs a one-shot source",
              )
            }
          _ => ()
        }
      }
      let _ = name
      Ok(())
    }
  }
}

///|
/// Counts matching minutes in the inclusive minute range [from_minute,
/// to_minute]. Used to account for scheduled fires the runner missed while it
/// was not running. Bounded: a runner down for more than a year reports the
/// first year's misses rather than looping forever.
fn cron_count_matches(
  expr : CronExpr,
  from_minute : Int64,
  to_minute : Int64,
) -> Int64 {
  let max_scan : Int64 = 527040L
  let mut m = from_minute
  let end = if to_minute > from_minute + max_scan {
    from_minute + max_scan
  } else {
    to_minute
  }
  let mut n = 0L
  while m <= end {
    if cron_matches(expr, m * 60000L) {
      n = n + 1L
    }
    m = m + 1L
  }
  n
}

///|
/// The next matching fire instant strictly after the minute containing
/// `now_ms` (UTC, ms). None only when no match exists within ~4 years (bad
/// impossible date, e.g. Feb 30). Feb 29 schedules are found within that
/// window, so leap-day jobs are not silently dropped.
fn cron_next_after(expr : CronExpr, now_ms : Int64) -> Int64? {
  let max_minutes : Int64 = 2110000L
  let start = now_ms / 60000L + 1L
  let mut m = start
  let limit = start + max_minutes
  while m <= limit {
    if cron_matches(expr, m * 60000L) {
      return Some(m * 60000L)
    }
    m = m + 1L
  }
  None
}

///|
fn cron_pad(n : Int32, width : Int32) -> String {
  let s = n.to_string()
  let mut out = ""
  let mut i = s.length()
  while i < width {
    out = out + "0"
    i = i + 1
  }
  out + s
}

///|
/// Formats an epoch-ms instant as `YYYY-MM-DDTHH:MM:SS.mmmZ` (UTC). The
/// scheduler CLI uses this for `next_fire=` so an operator can read it.
fn cron_iso_utc(ms : Int64) -> String {
  let total_minutes = ms / 60000L
  let sec_ms = (ms % 60000L + 60000L) % 60000L
  let days = total_minutes / 1440L
  let min_of_day = (total_minutes % 1440L + 1440L) % 1440L
  let (year, month, day, _) = cron_civil_from_days(days)
  let hour = (min_of_day / 60L).to_int()
  let minute = (min_of_day % 60L).to_int()
  let second = (sec_ms / 1000L).to_int()
  let milli = (sec_ms % 1000L).to_int()
  "\{year}-\{cron_pad(month, 2)}-\{cron_pad(day, 2)}T\{cron_pad(hour, 2)}:\{cron_pad(minute, 2)}:\{cron_pad(second, 2)}.\{cron_pad(milli, 3)}Z"
}
