// SPDX-License-Identifier: Apache-2.0
// Shared scalar rolling semantics for std.aggregate.
//
// Both the row-engine window emitter and the offline columnar batch kernel
// call these functions, so the arithmetic order (and therefore the byte
// text of every emitted number) has a single source. Callers select the
// numeric values of the window first (nulls are skipped, arrival order is
// kept) and pass them as a contiguous slice; `rolling_scalar_value` never
// allocates except percentile's sorted copy.
//
// Two-pass operators are deliberate: `mad`, `mse` and `slope` compute the
// mean first and then walk the values again, matching the equivalent mbel
// array expressions (`mean` then `map(# - m)`). The older `var`/`stddev`/
// `stddevs` keep the E[x^2]-E[x]^2 formula for state-file compatibility.

///|
/// Evaluates one scalar rolling aggregate over `vals[start .. start+len)`.
/// Returns `(value, valid)`; invalid means the emitted JSON is `null`.
/// `count` over a field counts numeric values (the selected row count is
/// passed by callers for fieldless count); `p` is percentile's nearest-rank
/// integer, `offset` is lag's look-back distance.
pub fn rolling_scalar_value(
  op : String,
  vals : Array[Double],
  start : Int32,
  len : Int32,
  p : Int64,
  offset : Int64,
) -> (Double, Bool) {
  let n = len
  match op {
    "count" => (n.to_double(), true)
    "sum" =>
      if n == 0 {
        (0.0, false)
      } else {
        let mut s = 0.0
        let mut i = 0
        while i < n {
          s += vals[start + i]
          i += 1
        }
        (s, true)
      }
    "avg" =>
      if n == 0 {
        (0.0, false)
      } else {
        let mut s = 0.0
        let mut i = 0
        while i < n {
          s += vals[start + i]
          i += 1
        }
        (s / n.to_double(), true)
      }
    "min" =>
      if n == 0 {
        (0.0, false)
      } else {
        let mut best = vals[start]
        let mut i = 1
        while i < n {
          let v = vals[start + i]
          if v < best {
            best = v
          }
          i += 1
        }
        (best, true)
      }
    "max" =>
      if n == 0 {
        (0.0, false)
      } else {
        let mut best = vals[start]
        let mut i = 1
        while i < n {
          let v = vals[start + i]
          if v > best {
            best = v
          }
          i += 1
        }
        (best, true)
      }
    "stddev" | "var" =>
      if n == 0 {
        (0.0, false)
      } else {
        let mut s = 0.0
        let mut ss = 0.0
        let mut i = 0
        while i < n {
          let v = vals[start + i]
          s += v
          ss += v * v
          i += 1
        }
        let nn = n.to_double()
        let mean = s / nn
        let variance = ss / nn - mean * mean
        let clamped = if variance < 0.0 { 0.0 } else { variance }
        if op == "var" {
          (clamped, true)
        } else {
          (sqrt_double(clamped), true)
        }
      }
    "stddevs" =>
      if n < 2 {
        (0.0, false)
      } else {
        let mut s = 0.0
        let mut ss = 0.0
        let mut i = 0
        while i < n {
          let v = vals[start + i]
          s += v
          ss += v * v
          i += 1
        }
        let nn = n.to_double()
        let mean = s / nn
        let variance = ss / nn - mean * mean
        let clamped = if variance < 0.0 { 0.0 } else { variance }
        (sqrt_double(clamped * nn / (nn - 1.0)), true)
      }
    "percentile" =>
      if n == 0 {
        (0.0, false)
      } else if p <= 0L {
        let mut best = vals[start]
        let mut i = 1
        while i < n {
          let v = vals[start + i]
          if v < best {
            best = v
          }
          i += 1
        }
        (best, true)
      } else if p >= 100L {
        let mut best = vals[start]
        let mut i = 1
        while i < n {
          let v = vals[start + i]
          if v > best {
            best = v
          }
          i += 1
        }
        (best, true)
      } else {
        let sorted : Array[Double] = []
        let mut si = 0
        while si < n {
          sorted.push(vals[start + si])
          si += 1
        }
        sorted.sort()
        let nn = n.to_int64()
        let mut rank = (p * nn + 99L) / 100L
        if rank < 1L {
          rank = 1L
        }
        if rank > nn {
          rank = nn
        }
        (sorted[rank.to_int() - 1], true)
      }
    "last_value" =>
      if n == 0 {
        (0.0, false)
      } else {
        (vals[start + n - 1], true)
      }
    "mad" =>
      if n == 0 {
        (0.0, false)
      } else {
        let mut s = 0.0
        let mut i = 0
        while i < n {
          s += vals[start + i]
          i += 1
        }
        let mean = s / n.to_double()
        let mut dev = 0.0
        i = 0
        while i < n {
          let d = vals[start + i] - mean
          dev += if d < 0.0 { -d } else { d }
          i += 1
        }
        (dev / n.to_double(), true)
      }
    "mse" =>
      if n == 0 {
        (0.0, false)
      } else {
        let mut s = 0.0
        let mut i = 0
        while i < n {
          s += vals[start + i]
          i += 1
        }
        let mean = s / n.to_double()
        let mut ss = 0.0
        i = 0
        while i < n {
          let d = vals[start + i] - mean
          ss += d * d
          i += 1
        }
        (ss / n.to_double(), true)
      }
    "slope" =>
      if n < 2 {
        (0.0, false)
      } else {
        let mut s = 0.0
        let mut i = 0
        while i < n {
          s += vals[start + i]
          i += 1
        }
        let mean = s / n.to_double()
        let center = (n - 1).to_double() / 2.0
        let mut num = 0.0
        let mut den = 0.0
        i = 0
        while i < n {
          let dx = i.to_double() - center
          den += dx * dx
          let term = dx * (vals[start + i] - mean)
          if i == 0 {
            num = term
          } else {
            num += term
          }
          i += 1
        }
        (num / den, true)
      }
    "argmax" =>
      if n == 0 {
        (0.0, false)
      } else {
        let mut best = vals[start]
        let mut at = 0
        let mut i = 1
        while i < n {
          let v = vals[start + i]
          if v > best {
            best = v
            at = i
          }
          i += 1
        }
        (at.to_double(), true)
      }
    "argmin" =>
      if n == 0 {
        (0.0, false)
      } else {
        let mut best = vals[start]
        let mut at = 0
        let mut i = 1
        while i < n {
          let v = vals[start + i]
          if v < best {
            best = v
            at = i
          }
          i += 1
        }
        (at.to_double(), true)
      }
    "lag" =>
      if offset < 0L || offset >= n.to_int64() {
        (0.0, false)
      } else {
        (vals[start + n - offset.to_int() - 1], true)
      }
    _ => (0.0, false)
  }
}

///|
/// Formats the `collect` array text over `vals[start .. start+len)` in arrival
/// order. Shared so the row and columnar emitters format the same bytes.
pub fn rolling_collect_text(
  vals : Array[Double],
  start : Int32,
  len : Int32,
) -> String {
  let sb = StringBuilder::new()
  sb.write_string("[")
  let mut i = 0
  while i < len {
    if i > 0 {
      sb.write_string(",")
    }
    sb.write_string(vals[start + i].to_string())
    i += 1
  }
  sb.write_string("]")
  sb.to_string()
}
