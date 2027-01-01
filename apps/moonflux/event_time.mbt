// SPDX-License-Identifier: Apache-2.0
// Host-side event-time extraction for the opt-in A0 watermark policy.
//
// The host reads the configured top-level JSON field from each primary-source
// record before transforms. There is exactly one parser per format: epoch_ms
// numbers here, ISO-8601 text through the same operator-sdk parser used by the
// join/as-of transforms and the timestamp operators. No clock or randomness is
// read here.

///|
/// Event time of one record in epoch milliseconds.
fn event_time_of_record(
  record : @protocol.Record,
  field : String,
  format : String,
) -> Result[Int64, String] {
  let text = @utf8.decode_lossy(record.value[0:record.value.length()])
  let doc = @json.parse(text[0:text.length()]) catch {
    e => return Err("record value is not JSON: \{e}")
  }
  let node = match doc.value(field) {
    Some(value) => value
    None =>
      return Err(
        "record has no event-time field '\{field}' (configured by watermark.event_time)",
      )
  }
  match format {
    "epoch_ms" =>
      match node {
        Number(n, ..) => {
          let i = n.to_int64()
          if n < -9007199254740991.0 ||
            n > 9007199254740991.0 ||
            i.to_double() != n {
            return Err(
              "event-time field '\{field}' must be a safe integer for epoch_ms (got \{n})",
            )
          }
          Ok(i)
        }
        _ =>
          Err(
            "event-time field '\{field}' must be a number for epoch_ms (got \{node.stringify()})",
          )
      }
    "iso8601" =>
      match node {
        String(text) =>
          match @sdk.parse_iso8601_ms(text) {
            Ok(ms) => Ok(ms)
            Err(e) => Err("event-time field '\{field}': \{e}")
          }
        _ =>
          Err(
            "event-time field '\{field}' must be an ISO-8601 string for iso8601 (got \{node.stringify()})",
          )
      }
    _ => Err("unsupported event-time watermark format '\{format}'")
  }
}

///|
/// Maximum event time across a batch's primary-source records, or None for an
/// empty batch. Every record must carry a valid time: a configured event-time
/// watermark fails closed instead of skipping bad records silently.
fn batch_max_event_time(
  records : Array[@protocol.Record],
  field : String,
  format : String,
) -> Result[Int64?, String] {
  let mut max : Int64? = None
  for i, record in records {
    let ms = match event_time_of_record(record, field, format) {
      Ok(ms) => ms
      Err(e) => return Err("record \{i}: \{e}")
    }
    max = match max {
      None => Some(ms)
      Some(seen) => Some(if ms > seen { ms } else { seen })
    }
  }
  Ok(max)
}
