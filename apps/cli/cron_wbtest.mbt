// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the task-set cron expressions: parsing is strict and
// matching is a pure function of (expression, now_ms) in UTC, so the runner's
// "same minute once / no catch-up" bookkeeping is anchored on a deterministic
// minute predicate.

///|
fn expect_cron_ok(expr : String) -> CronExpr {
  match parse_cron(expr) {
    Ok(c) => c
    Err(e) => fail("expected \{expr} to parse, got: \{e}")
  }
}

///|
test "cron: a daily 02:00 expression matches only that UTC minute" {
  let c = expect_cron_ok("0 2 * * *")
  // 2026-12-27T02:00:00Z (Sunday)
  assert_true(cron_matches(c, 1798336800000L))
  // 2026-12-27T02:01:00Z
  assert_false(cron_matches(c, 1798336860000L))
  // 2026-12-27T00:00:00Z
  assert_false(cron_matches(c, 1798329600000L))
}

///|
test "cron: steps, ranges, lists and weekday restriction" {
  let c = expect_cron_ok("*/15 9-17 * * 1-5")
  // Monday 2026-12-28T09:15:00Z -> matches
  assert_true(cron_matches(c, 1798449300000L))
  // Monday 09:07 -> minute not multiple of 15
  assert_false(cron_matches(c, 1798448820000L))
  // Sunday 09:15 -> weekday restriction excludes it
  assert_false(cron_matches(c, 1798449300000L - 86400000L))
}

///|
test "cron: day-of-month and day-of-week combine with OR when both restricted" {
  // 1st of month OR any Sunday; 2026-12-27 is a Sunday
  let c = expect_cron_ok("0 0 1 * 0")
  assert_true(cron_matches(c, 1798329600000L))
  // Thursday 2026-12-31T00:00Z: neither the 1st nor a Sunday
  assert_false(cron_matches(c, 1798675200000L))
}

///|
test "cron: malformed expressions are refused by name" {
  assert_true(cron_rejected("60 * * * *"))
  assert_true(cron_rejected("* 24 * * *"))
  assert_true(cron_rejected("0 2 * *"))
  assert_true(cron_rejected("0 2 * * * *"))
  assert_true(cron_rejected("foo * * * *"))
  assert_true(cron_rejected("*/0 * * * *"))
  assert_true(cron_rejected("0 2 32 * *"))
  assert_true(cron_rejected("0 2 * 13 *"))
  assert_true(cron_rejected("0 2 * * 8"))
  // Sunday aliases: 0 and 7 both accepted
  let _ = expect_cron_ok("0 0 * * 7")
  // whitespace around and repeated spaces do not change the field count
  let _ = expect_cron_ok("  0  2 * * *  ")
}

///|
fn cron_rejected(expr : String) -> Bool {
  match parse_cron(expr) {
    Ok(_) => false
    Err(_) => true
  }
}

///|
test "cron: minute number is stable within a minute and advances at the boundary" {
  assert_eq(cron_minute_of(1798336800000L), 1798336800000L / 60000L)
  assert_eq(cron_minute_of(1798336800000L + 59999L), 1798336800000L / 60000L)
  assert_eq(
    cron_minute_of(1798336800000L + 60000L),
    1798336800000L / 60000L + 1L,
  )
}

///|
test "cron: next fire is strictly after the current minute and is the next day for a daily job" {
  let c = expect_cron_ok("0 2 * * *")
  // 2026-12-27T02:00:10Z is inside the matching minute; next after it is the next day
  let now = 1798336800000L + 10000L
  let next = cron_next_after(c, now)
  assert_true(next == Some(1798423200000L))
  // 2026-12-27T01:59:00Z -> next is 02:00 the same day
  assert_true(cron_next_after(c, 1798336740000L) == Some(1798336800000L))
}

///|
test "cron: missed matching minutes are counted across a downtime" {
  let c = expect_cron_ok("*/30 * * * *")
  // one hour of matching minutes: 00:00 and 00:30 = 2 (inclusive minute range)
  assert_eq(
    cron_count_matches(
      c,
      1798329600000L / 60000L,
      1798329600000L / 60000L + 59L,
    ),
    2L,
  )
  let daily = expect_cron_ok("0 2 * * *")
  // two days of downtime -> 2 missed fires
  assert_eq(
    cron_count_matches(
      daily,
      1798329600000L / 60000L,
      1798329600000L / 60000L + 2879L,
    ),
    2L,
  )
}

///|
test "cron: iso formatter renders UTC with millis" {
  assert_eq(cron_iso_utc(1798336800000L), "2026-12-27T02:00:00.000Z")
  assert_eq(cron_iso_utc(1798336800123L), "2026-12-27T02:00:00.123Z")
}
