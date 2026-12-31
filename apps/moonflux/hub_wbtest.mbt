// SPDX-License-Identifier: Apache-2.0
// White-box tests for the overload reserve in the process-wide rate limiter.

///|
test "the reserve can be spent by high priority but not by normal priority" {
  let limiter = RateLimiter::{
    max_rps: 2,
    reserve: 1,
    tokens: 0.0,
    last_ms: 0L,
    rejected: 0L,
    buckets: {},
  }
  let now = 1000L
  // The first request fills the bucket to 2. A normal request may spend the
  // surplus above the reserve (2 -> 1), but the next one needs 2 tokens and
  // is shed while the reserved token is still present.
  assert_true(limiter.allow(now, false))
  assert_true(!limiter.allow(now, false))
  // A high-priority request may spend the reserved token (1 -> 0).
  assert_true(limiter.allow(now, true))
  assert_true(!limiter.allow(now, true))
  assert_eq(limiter.rejected, 2L)
}

///|
test "reserve 0 preserves the plain token bucket" {
  let limiter = RateLimiter::{
    max_rps: 1,
    reserve: 0,
    tokens: 0.0,
    last_ms: 0L,
    rejected: 0L,
    buckets: {},
  }
  let now = 1000L
  assert_true(limiter.allow(now, false))
  assert_true(!limiter.allow(now, false))
  assert_eq(limiter.rejected, 1L)
}
