// SPDX-License-Identifier: Apache-2.0
// White-box tests for the operator call boundary.

///|
test "the default operator batch cap leaves headroom for the tumble time-field scan" {
  // 128 records of the unreal window sample exhausted the internal 50M fuel
  // budget in operator-tumble (measured 2026-12-29); 96 and 64 complete. The
  // cap is a policy bound, not an operator semantic.
  assert_eq(DEFAULT_OP_BATCH_RECORDS, 64)
}
